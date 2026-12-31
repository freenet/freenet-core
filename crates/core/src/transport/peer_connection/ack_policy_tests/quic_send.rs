//! A connection's data on a QUIC path, and what goes on UDP when the path cannot
//! take it (#5940 e5b-6). A real path on `VirtualTime` and a real connection, with
//! the route the session would hand it. The peer is a path of its own, read
//! directly, and UDP is the connection's wire. The connection runs on `RealTime`
//! with tokio's clock paused ([`frozen_single`]), so it does not move and only the
//! path's deadlines come due.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::FutureExt;
use tokio::sync::oneshot;

use super::*;
use crate::transport::StreamSendOutcome;
use crate::transport::peer_connection::streaming::StreamHandle;
use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
use crate::transport::quic::path::tests::DropFrom;
use crate::transport::quic::path::{
    QuicInboundOutcome as Q, QuicPathLimits, QuicSendEvent as E, QuicSendResult as R, SendKind,
    data_channels, stop_code,
};
use crate::transport::quic::upgrade::data_route::{DataRoute, RouteNote, SHORT_QUEUE_CAPACITY};
use crate::transport::quic::upgrade::driver::PathClock;
use crate::transport::quic::upgrade::driver::tests::{DataPath, data_path_to, run_bounded};

struct Rig {
    e: End,
    path: DataPath,
    route: DataRoute,
    worker: tokio::task::JoinHandle<()>,
}

impl Rig {
    fn stats(&self) -> &crate::transport::quic::path::QuicPathStats {
        self.route.path().stats()
    }

    fn flightsize(&self) -> usize {
        self.e.conn.remote_conn.congestion_controller.flightsize()
    }

    /// The data this end put on UDP since the last call.
    fn udp_data(&mut self) -> UdpData {
        let mut data = UdpData::default();
        for message in self.e.drain_sent() {
            if let SymmetricMessagePayload::ShortMessage { payload } = &message.payload {
                data.ids.push(message.packet_id);
                data.shorts.push(payload.to_vec());
            } else if let SymmetricMessagePayload::StreamFragment {
                stream_id, payload, ..
            } = &message.payload
            {
                data.ids.push(message.packet_id);
                data.stream_ids.push(*stream_id);
                data.stream_bytes.extend_from_slice(payload);
            }
        }
        data
    }

    /// Every `Short` the peer has received so far.
    fn delivered_shorts(&mut self) -> Vec<Vec<u8>> {
        let inbound = self.path.peer_inbound();
        let mut delivered = Vec::new();
        while let Ok(short) = inbound.shorts.try_recv() {
            delivered.push(short.payload().to_vec());
        }
        delivered
    }

    /// Acknowledge `ids` as the peer's UDP session would, and let `recv` read it.
    async fn ack(&mut self, ids: &[u32]) {
        for (packet_id, receipts) in (9_000..).zip(ids.chunks(32)) {
            let packet = SymmetricMessage::serialize_msg_to_packet_data(
                packet_id,
                SymmetricMessagePayload::NoOp,
                &self.e.inbound_key,
                receipts.to_vec(),
            )
            .expect("encrypt");
            let queued = self
                .e
                .queued(PacketData::<UnknownEncryption>::from_buf(packet.data()));
            let inbound = self.e.inbound.clone();
            inbound.send(queued).await.expect("deliver");
        }
        // Fewer turns than `quic::tests::drive` takes between two moves of
        // virtual time (64), so the clock moves at most about once during
        // this wait, not several times. With 256 turns, once only long timers
        // were armed (every byte already in flight at a close), each move was
        // an idle-timeout jump and the run passed its 600 s limit inside it.
        let turns = async {
            for _ in 0..48 {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            biased;
            _ = self.e.conn.recv() => {}
            () = turns => {}
        }
    }

    /// Run `recv` long enough to take the result of every finished send task.
    async fn collect_tasks(&mut self) {
        self.ack(&[]).await;
    }

    /// Fill every uni stream the peer allows with one it is still reading,
    /// whatever its limit now (`config::DATA_START_UNI_STREAMS` on a fresh
    /// data path). The next send on the path cannot open a stream.
    fn hold_stream_credit(&self) -> impl Future<Output = Vec<quinn::SendStream>> + use<> {
        let connection = self.route.path().connection().inner().clone();
        let time = self.path.time.clone();
        async move {
            // Let the peer's limit reach this side.
            time.sleep(Duration::from_millis(50)).await;
            let mut held = Vec::new();
            while let Some(stream) = futures::FutureExt::now_or_never(connection.open_uni()) {
                let mut stream = stream.expect("open");
                let header =
                    FrameHeader::stream(StreamId::next(), 1000, 0).expect("a valid header");
                stream.write_all(&header.encode()).await.expect("header");
                held.push(stream);
            }
            time.sleep(Duration::from_millis(50)).await;
            held
        }
    }
}

use crate::transport::quic::config::{MAX_UNI_STREAMS, STREAMED_SEND_LIMIT};
use crate::transport::quic::framing::FrameHeader;
use crate::transport::quic::path::STALLED_SENDS_LIMIT;

#[derive(Default)]
struct UdpData {
    ids: Vec<u32>,
    shorts: Vec<Vec<u8>>,
    stream_ids: Vec<StreamId>,
    stream_bytes: Vec<u8>,
}

fn message(i: u32) -> Vec<u8> {
    let mut bytes = vec![7u8; 200];
    bytes[..4].copy_from_slice(&i.to_be_bytes());
    bytes
}

fn sorted(mut messages: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    messages.sort();
    messages
}

/// Bytes that show where in a message each one sits.
fn bytes_of(len: usize) -> Bytes {
    (0..len).map(|i| (i / 7) as u8).collect::<Vec<_>>().into()
}

fn run<F, Fut>(network: &'static str, peer_limits: QuicPathLimits, test: F)
where
    F: FnOnce(Rig) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    run_with(network, QuicPathLimits::DEFAULT, peer_limits, test);
}

/// [`run`] with our side's path limits given too.
fn run_with<F, Fut>(
    network: &'static str,
    our_limits: QuicPathLimits,
    peer_limits: QuicPathLimits,
    test: F,
) where
    F: FnOnce(Rig) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    run_bounded(move || async move {
        let mut e = frozen_single();
        let (data, inbox) = data_channels();
        e.conn.attach_quic_inbox(inbox);
        let path = data_path_to(
            network,
            our_limits,
            peer_limits,
            e.conn.inbound_budget(),
            data,
        )
        .await;
        let ours = path.ours_handle();
        ours.enable_data();
        let time = path.time.clone();
        let (route, worker) = DataRoute::new(
            ours,
            PathClock::Virtual(time.clone()),
            Arc::new(e.conn.udp_sender()),
            RouteNote::default(),
        );
        e.conn.quic_route_for_test = Some(route.clone());
        let worker = tokio::spawn(worker);
        (
            time,
            test(Rig {
                e,
                path,
                route,
                worker,
            }),
        )
    });
}

/// With the route up, each kind of message arrives from the path and UDP carries
/// no data at all, with nothing in flight. The result of each send is `Sent`,
/// under its kind, and the stream's sender hears `Delivered`.
#[test]
fn a_message_of_each_kind_goes_on_the_path_and_not_on_udp() {
    run(
        "quic-send-each-kind",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let short = message(1);
            rig.e.conn.send_serialized(short.clone()).await.unwrap();

            let large = vec![3u8; 4000];
            rig.e.conn.send_serialized(large.clone()).await.unwrap();

            let id = StreamId::next();
            let stream = bytes_of(50_000);
            let (done, heard) = oneshot::channel();
            rig.e
                .conn
                .outbound_stream_with_id(
                    id,
                    stream.clone(),
                    Some(Bytes::from_static(b"meta")),
                    Some(done),
                    None,
                )
                .await;

            let piped_id = StreamId::next();
            let piped = StreamHandle::new(StreamId::next(), 1000);
            piped.push_fragment(1, bytes_of(1000)).unwrap();
            rig.e
                .conn
                .pipe_stream_to_remote(
                    piped_id,
                    crate::transport::IncomingStream::from(piped),
                    None,
                    None,
                )
                .await;

            rig.path.settle(Duration::from_secs(2)).await;
            rig.collect_tasks().await;

            assert_eq!(rig.delivered_shorts(), sorted(vec![short, large]));
            let inbound = rig.path.peer_inbound();
            let first = inbound.streams.try_recv().expect("the stream arrived");
            assert_eq!(first.stream_id, id);
            assert_eq!(first.metadata.as_deref(), Some(&b"meta"[..]));
            assert_eq!(first.handle.assemble().await.unwrap(), stream.to_vec());
            let second = inbound.streams.try_recv().expect("the pipe arrived");
            assert_eq!(second.stream_id, piped_id);
            assert_eq!(second.handle.assemble().await.unwrap(), bytes_of(1000));

            assert_eq!(heard.await.unwrap(), StreamSendOutcome::Delivered);
            let udp = rig.udp_data();
            assert!(udp.ids.is_empty(), "UDP carried data: {:?}", udp.ids);
            assert_eq!(rig.flightsize(), 0);
            for kind in SendKind::ALL {
                assert_eq!(rig.stats().send_count(kind, R::Sent), 1, "{kind:?}");
            }
            assert_eq!(rig.e.conn.telemetry_test_counts.outbound_streams_failed, 0);
        },
    );
}

/// #6143: with the route up, an observed send of either size goes on the path
/// and is reported `Unobserved`, with its completion sender dropped: the path
/// reports no per-message fate. The messages arrive as `send_serialized`'s do.
#[test]
fn an_observed_send_on_the_path_is_unobserved() {
    run(
        "quic-send-observed",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let short = message(1);
            let (tx, short_fate) = oneshot::channel();
            let observed = rig
                .e
                .conn
                .send_serialized_observed(short.clone(), tx)
                .await
                .unwrap();
            assert_eq!(observed, crate::transport::ObservedSend::Unobserved);
            assert!(short_fate.await.is_err(), "no fate is reported");

            let large = vec![3u8; 4000];
            let (tx, large_fate) = oneshot::channel();
            let observed = rig
                .e
                .conn
                .send_serialized_observed(large.clone(), tx)
                .await
                .unwrap();
            assert_eq!(observed, crate::transport::ObservedSend::Unobserved);
            assert!(large_fate.await.is_err(), "no fate is reported");

            rig.path.settle(Duration::from_secs(2)).await;
            rig.collect_tasks().await;
            assert_eq!(rig.delivered_shorts(), sorted(vec![short, large]));
            let udp = rig.udp_data();
            assert!(udp.ids.is_empty(), "UDP carried data: {:?}", udp.ids);
        },
    );
}

/// The queue takes its capacity and the rest goes on UDP at once, each counted.
/// Every message arrives once, by one route or the other.
#[test]
fn a_full_queue_overflows_to_udp_and_nothing_is_lost() {
    run(
        "quic-send-overflow",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let over = 5;
            let total = SHORT_QUEUE_CAPACITY as u32 + over;
            // No await that yields, so the worker takes nothing between these.
            for i in 0..total {
                rig.e.conn.send_serialized(message(i)).await.unwrap();
            }
            assert_eq!(
                rig.stats().send_event_count(E::ShortOverflowUdp),
                u64::from(over)
            );
            let udp = rig.udp_data();
            assert_eq!(
                sorted(udp.shorts),
                sorted(
                    (SHORT_QUEUE_CAPACITY as u32..total)
                        .map(message)
                        .collect::<Vec<_>>()
                ),
                "the newest went on UDP, each once"
            );
            rig.path.settle(Duration::from_secs(2)).await;
            let on_path = rig.delivered_shorts();
            assert_eq!(
                sorted(on_path),
                sorted(
                    (0..SHORT_QUEUE_CAPACITY as u32)
                        .map(message)
                        .collect::<Vec<_>>()
                ),
                "the queue reached the peer, each once"
            );
            assert_eq!(
                rig.stats().send_count(SendKind::Short, R::Sent),
                SHORT_QUEUE_CAPACITY as u64
            );
        },
    );
}

/// [`a_full_queue_overflows_to_udp_and_nothing_is_lost`] with the build constant
/// false (a child process, `breaker::run_with_no_udp_fallback`): an existing route
/// has no UDP fallback, so what the queue cannot take is dropped and counted, and
/// nothing goes on UDP and no overflow is counted.
#[test]
fn with_no_udp_fallback_a_full_queue_drops_what_it_cannot_take() {
    if !crate::transport::quic::breaker::run_with_no_udp_fallback(
        module_path!(),
        "with_no_udp_fallback_a_full_queue_drops_what_it_cannot_take",
    ) {
        return;
    }
    run(
        "quic-send-overflow-no-udp",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let over = 5;
            let total = SHORT_QUEUE_CAPACITY as u32 + over;
            for i in 0..total {
                rig.e.conn.send_serialized(message(i)).await.unwrap();
            }
            assert_eq!(rig.stats().send_event_count(E::ShortOverflowUdp), 0);
            assert_eq!(
                rig.stats().send_count(SendKind::Short, R::Dropped),
                u64::from(over),
                "each short past the queue is counted dropped"
            );
            let udp = rig.udp_data();
            assert!(
                udp.shorts.is_empty(),
                "nothing went on UDP: {:?}",
                udp.shorts
            );
            rig.path.settle(Duration::from_secs(2)).await;
            assert_eq!(
                sorted(rig.delivered_shorts()),
                sorted(
                    (0..SHORT_QUEUE_CAPACITY as u32)
                        .map(message)
                        .collect::<Vec<_>>()
                ),
                "the queue reached the peer, each once"
            );
        },
    );
}

/// A message sent after the route's path ended finds the queue closed: with the
/// build constant false it is dropped and counted, not sent on UDP (a child
/// process, `breaker::run_with_no_udp_fallback`).
#[test]
fn with_no_udp_fallback_a_short_after_the_path_ended_is_dropped() {
    if !crate::transport::quic::breaker::run_with_no_udp_fallback(
        module_path!(),
        "with_no_udp_fallback_a_short_after_the_path_ended_is_dropped",
    ) {
        return;
    }
    run(
        "quic-send-closed-no-udp",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            rig.route
                .path()
                .close(crate::transport::metrics::QuicCloseCode::Downgrade);
            rig.path.settle(Duration::from_millis(50)).await;
            assert!(
                rig.worker.is_finished(),
                "the worker ends once the path has"
            );
            rig.e.conn.send_serialized(message(1)).await.unwrap();
            assert!(rig.udp_data().shorts.is_empty(), "nothing went on UDP");
            assert_eq!(rig.stats().send_count(SendKind::Short, R::Dropped), 1);
        },
    );
}

/// A send on a route never waits in the connection's task, however stuck the path
/// is: with every stream credit held, nothing of the queue can leave, so each
/// message past its capacity would wait if the queue were awaited. The first poll
/// of each `send_serialized` must finish it.
#[test]
fn a_short_never_waits_for_the_path() {
    run(
        "quic-send-no-wait",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let _held = rig.hold_stream_credit().await;
            for i in 0..(SHORT_QUEUE_CAPACITY as u32 * 2 + 64) {
                // The wire is a tokio channel, which yields once a poll has used
                // its budget. That is the test socket, not the route.
                if i % 32 == 0 {
                    tokio::task::yield_now().await;
                }
                rig.e
                    .conn
                    .send_serialized(message(i))
                    .now_or_never()
                    .expect("a short must not wait for the path")
                    .unwrap();
            }
        },
    );
}

/// A path closed with sends in flight and the queue full: nothing is lost and
/// nothing goes twice. Every message goes on UDP once, the peer holds none of them,
/// and the sends the path took report `NotOpened`.
#[test]
fn a_path_closed_with_a_full_queue_hands_every_message_to_udp_once() {
    run(
        "quic-send-close-drain",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let _held = rig.hold_stream_credit().await;
            let total = SHORT_QUEUE_CAPACITY as u32;
            for i in 0..total {
                rig.e.conn.send_serialized(message(i)).await.unwrap();
            }
            // The worker takes what it can start, and those sends wait for credit.
            rig.path.settle(Duration::from_millis(50)).await;
            rig.route
                .path()
                .close(crate::transport::metrics::QuicCloseCode::Downgrade);
            rig.path.settle(Duration::from_millis(50)).await;

            let udp = rig.udp_data();
            assert_eq!(
                sorted(udp.shorts),
                sorted((0..total).map(message).collect::<Vec<_>>()),
                "each message once"
            );
            assert!(rig.delivered_shorts().is_empty());
            assert_eq!(
                rig.stats().send_count(SendKind::Short, R::NotOpenedUdp),
                u64::from(MAX_UNI_STREAMS),
                "the worker held this many"
            );
            assert!(
                rig.worker.is_finished(),
                "the worker ends once the path has and its queue is empty"
            );

            // A message sent after the end finds the queue closed.
            rig.e.conn.send_serialized(message(total)).await.unwrap();
            assert_eq!(rig.udp_data().shorts, vec![message(total)]);
            assert_eq!(
                rig.stats().send_event_count(E::ShortOverflowUdp),
                0,
                "a closed queue is not an overflow"
            );
        },
    );
}

/// The peer gets a message and every acknowledgement is lost. The sender cannot
/// know, reports `MaybeDelivered`, and sends nothing on UDP: one delivery.
#[test]
fn a_message_whose_ack_is_lost_is_delivered_once() {
    run(
        "quic-send-lost-ack",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let silenced = DropFrom::new("quic-send-lost-ack", &[rig.path.peer_addr()]);
            rig.e.conn.send_serialized(message(1)).await.unwrap();
            rig.path.settle(Duration::from_secs(7)).await;
            drop(silenced);

            assert_eq!(
                rig.stats().send_count(SendKind::Short, R::MaybeDelivered),
                1
            );
            assert!(rig.udp_data().ids.is_empty());
            assert_eq!(rig.delivered_shorts(), vec![message(1)]);
        },
    );
}

/// Each way onto UDP from the path leaves flight size where the UDP code expects
/// it: charged for what the socket took, and back to 0 once it is acknowledged.
#[test]
fn flight_size_returns_to_zero_after_each_way_to_udp() {
    run(
        "quic-send-flight",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            // The queue overflows.
            for i in 0..=SHORT_QUEUE_CAPACITY as u32 {
                rig.e.conn.send_serialized(message(i)).await.unwrap();
            }
            let overflow = rig.udp_data();
            assert_eq!(overflow.ids.len(), 1);
            assert!(rig.flightsize() > 0);
            rig.ack(&overflow.ids).await;
            assert_eq!(rig.flightsize(), 0, "after an overflow");
            rig.path.settle(Duration::from_secs(1)).await;

            // The worker's own fallback: a short that could not open a stream.
            let held = rig.hold_stream_credit().await;
            rig.e.conn.send_serialized(message(1000)).await.unwrap();
            rig.path.settle(Duration::from_secs(2)).await;
            let timed_out = rig.udp_data();
            assert_eq!(timed_out.shorts, vec![message(1000)]);
            assert!(rig.flightsize() > 0);
            rig.ack(&timed_out.ids).await;
            assert_eq!(rig.flightsize(), 0, "after a send that timed out");

            // A stream on UDP under its id.
            let id = StreamId::next();
            rig.e
                .conn
                .outbound_stream_with_id(id, bytes_of(3000), None, None, None)
                .await;
            rig.path.settle(Duration::from_secs(3)).await;
            tokio::task::yield_now().await;
            let stream = rig.udp_data();
            assert!(stream.ids.len() >= 2, "{:?}", stream.ids);
            assert!(rig.flightsize() > 0);
            rig.ack(&stream.ids).await;
            assert_eq!(rig.flightsize(), 0, "after a stream that did not open");
            drop(held);

            // The path's end drains the queue.
            rig.route
                .path()
                .close(crate::transport::metrics::QuicCloseCode::Downgrade);
            rig.path.settle(Duration::from_millis(50)).await;
            rig.e.conn.send_serialized(message(2000)).await.unwrap();
            let after_end = rig.udp_data();
            rig.ack(&after_end.ids).await;
            assert_eq!(rig.flightsize(), 0, "after the path ended");
        },
    );
}

/// A failed send on UDP charges nothing: the socket never took the packet.
#[test]
fn a_udp_send_that_fails_charges_no_flight_and_is_counted() {
    run(
        "quic-send-udp-fails",
        QuicPathLimits::DEFAULT,
        |rig| async move {
            rig.e
                .fail_sends
                .store(true, std::sync::atomic::Ordering::Relaxed);
            rig.route
                .path()
                .close(crate::transport::metrics::QuicCloseCode::Downgrade);
            rig.route.queue_short(message(1)).ok();
            rig.path.settle(Duration::from_millis(50)).await;
            assert_eq!(rig.flightsize(), 0);
            assert_eq!(rig.stats().send_event_count(E::UdpSendFailed), 1);
        },
    );
}

/// The largest message a queue takes still fits a packet on the way to UDP, with
/// no receipts beside it.
#[test]
fn the_largest_short_goes_on_udp_whole() {
    run(
        "quic-send-largest",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let largest = (0u64..)
                .take_while(|len| super::super::fits_one_packet(*len))
                .last()
                .unwrap() as usize;
            let bytes = vec![9u8; largest];
            rig.route
                .path()
                .close(crate::transport::metrics::QuicCloseCode::Downgrade);
            rig.path.settle(Duration::from_millis(50)).await;
            rig.route.queue_short(bytes.clone()).ok();
            rig.e.conn.send_serialized(bytes.clone()).await.unwrap();
            assert_eq!(rig.udp_data().shorts, vec![bytes]);
            assert_eq!(rig.stats().send_event_count(E::UdpSendFailed), 0);
        },
    );
}

/// A stream that cannot open goes on UDP under its own id with the whole payload,
/// and its completion goes with it: UDP's outcome is the one heard.
#[test]
fn a_stream_that_never_opened_goes_on_udp_under_its_id() {
    run(
        "quic-send-stream-udp",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let _held = rig.hold_stream_credit().await;
            let id = StreamId::next();
            let stream = bytes_of(3000);
            let (done, heard) = oneshot::channel();
            rig.e
                .conn
                .outbound_stream_with_id(id, stream.clone(), None, Some(done), None)
                .await;
            rig.path.settle(Duration::from_secs(3)).await;
            tokio::task::yield_now().await;

            let udp = rig.udp_data();
            assert!(udp.stream_ids.iter().all(|sent| *sent == id));
            assert_eq!(udp.stream_bytes, stream.to_vec());
            assert_eq!(heard.await.unwrap(), StreamSendOutcome::Delivered);
            assert_eq!(rig.stats().send_count(SendKind::Stream, R::NotOpenedUdp), 1);
        },
    );
}

/// A stream still waiting for the path when its connection drops does not go on
/// UDP instead: it ends with the connection.
#[test]
fn a_stream_waiting_for_the_path_ends_with_its_connection() {
    run(
        "quic-send-stream-conn-drop",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let _held = rig.hold_stream_credit().await;
            let (done, heard) = oneshot::channel();
            rig.e
                .conn
                .outbound_stream_with_id(StreamId::next(), bytes_of(3000), None, Some(done), None)
                .await;
            rig.path.settle(Duration::from_millis(100)).await;
            assert!(rig.udp_data().stream_ids.is_empty(), "still on the path");

            let End { conn, mut wire, .. } = rig.e;
            drop(conn);
            rig.path.settle(Duration::from_secs(3)).await;
            assert!(wire.try_recv().is_err(), "nothing may go on UDP");
            assert!(heard.await.is_err(), "the send ended without an outcome");
        },
    );
}

/// A message past one packet that cannot open goes on UDP as a stream of its own.
#[test]
fn a_large_short_that_never_opened_goes_on_udp_as_a_stream() {
    run(
        "quic-send-large-udp",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let _held = rig.hold_stream_credit().await;
            let bytes = bytes_of(4000);
            rig.e.conn.send_serialized(bytes.to_vec()).await.unwrap();
            rig.path.settle(Duration::from_secs(3)).await;
            tokio::task::yield_now().await;
            let udp = rig.udp_data();
            assert_eq!(udp.stream_bytes, bytes.to_vec());
            assert!(udp.stream_ids.iter().all(|id| !id.is_caller_named()));
            assert_eq!(
                rig.stats()
                    .send_count(SendKind::LargeShort, R::NotOpenedUdp),
                1
            );
        },
    );
}

/// The peer refuses data on a path this node set up for it: the message goes on
/// UDP under its id, it is counted, and the peer closes the path, so new sends go
/// on UDP.
#[test]
fn data_the_peer_refuses_goes_on_udp_and_the_peer_closes_the_path() {
    run(
        "quic-send-refused",
        QuicPathLimits::SHADOW,
        |mut rig| async move {
            let id = StreamId::next();
            let stream = bytes_of(100_000);
            let (done, heard) = oneshot::channel();
            rig.e
                .conn
                .outbound_stream_with_id(id, stream.clone(), None, Some(done), None)
                .await;
            rig.path.settle(Duration::from_secs(2)).await;
            tokio::task::yield_now().await;

            let udp = rig.udp_data();
            assert_eq!(udp.stream_bytes, stream.to_vec());
            assert!(udp.stream_ids.iter().all(|sent| *sent == id));
            assert_eq!(heard.await.unwrap(), StreamSendOutcome::Delivered);
            assert_eq!(rig.stats().send_count(SendKind::Stream, R::FailedUdp), 1);
            assert_eq!(rig.stats().send_event_count(E::DataRefused), 1);
            assert_eq!(rig.stats().stop_count(stop_code::NOT_ACCEPTING_DATA), 1);
            assert!(!rig.route.path().sends_data());
            // The receiver closed the path on its refusal, so the queue goes to
            // UDP too, and no send reaches the path again.
            assert!(
                rig.route.path().quinn_connection().close_reason().is_some(),
                "the receiver closed the path"
            );
            assert_eq!(rig.path.peer().stats().count(Q::ClosedRefusingData), 1);
            rig.path.settle(Duration::from_millis(50)).await;
            rig.e.conn.send_serialized(message(1)).await.unwrap();
            assert_eq!(rig.udp_data().shorts, vec![message(1)]);
            assert_eq!(rig.path.peer().stats().count(Q::RefusedNotAcceptingData), 1);
        },
    );
}

/// A peer short of room refuses a stream: `Dropped`, nothing on UDP, and the
/// connection goes on. A large short refused the same way goes on UDP, because UDP
/// does not charge a short and a message refused before anything was created
/// cannot arrive twice.
#[test]
fn a_stream_refused_for_room_is_dropped_and_a_short_is_not() {
    let limits = QuicPathLimits {
        max_bytes: 1024,
        ..QuicPathLimits::DEFAULT
    };
    run("quic-send-budget", limits, |mut rig| async move {
        let (done, heard) = oneshot::channel();
        rig.e
            .conn
            .outbound_stream_with_id(StreamId::next(), bytes_of(100_000), None, Some(done), None)
            .await;
        rig.path.settle(Duration::from_secs(1)).await;
        rig.collect_tasks().await;
        assert_eq!(heard.await.unwrap(), StreamSendOutcome::Dropped);
        assert!(
            rig.udp_data().ids.is_empty(),
            "a stream that opened stays dropped"
        );
        assert_eq!(rig.stats().send_count(SendKind::Stream, R::Dropped), 1);
        assert_eq!(rig.stats().stop_count(stop_code::BUDGET_REFUSED), 1);
        assert_eq!(rig.e.conn.telemetry_test_counts.outbound_streams_failed, 1);

        let bytes = bytes_of(100_000);
        rig.e.conn.send_serialized(bytes.to_vec()).await.unwrap();
        rig.path.settle(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(rig.udp_data().stream_bytes, bytes.to_vec());
        assert_eq!(
            rig.stats().send_count(SendKind::LargeShort, R::FailedUdp),
            1
        );
    });
}

/// A stream that opened and stopped moving is reset and is `Dropped`, never resent
/// under its id: the receiver may remember the id.
#[test]
fn a_stream_that_stalls_after_opening_is_dropped() {
    run(
        "quic-send-stalled",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let (done, heard) = oneshot::channel();
            let silenced = DropFrom::new("quic-send-stalled", &[rig.path.peer_addr()]);
            rig.e
                .conn
                .outbound_stream_with_id(
                    StreamId::next(),
                    bytes_of(8 * 1024 * 1024),
                    None,
                    Some(done),
                    None,
                )
                .await;
            rig.path.settle(Duration::from_secs(10)).await;
            drop(silenced);
            rig.collect_tasks().await;
            assert_eq!(heard.await.unwrap(), StreamSendOutcome::Dropped);
            assert!(rig.udp_data().ids.is_empty());
            assert_eq!(rig.flightsize(), 0);
            assert_eq!(rig.stats().send_count(SendKind::Stream, R::Dropped), 1);
        },
    );
}

/// A response charged to the outbound budget that stalls on the path is
/// dropped like any other stream, and its bytes, and so its charge, are
/// returned: through the connection's send, and through the native
/// connection's (`send_stream_with` with no UDP fallback).
#[test]
fn a_charged_stream_that_stalls_on_the_path_returns_its_charge() {
    use crate::node::outbound_budget::{OutboundPayloadBudget, SharedPayloadKey};
    run(
        "quic-send-charged-stalled",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let budget = OutboundPayloadBudget::with_caps(1 << 30, 1 << 29);
            let to = rig.e.conn.remote_conn.remote_addr;
            let len = 8 * 1024 * 1024;
            let charge = |n: u8| {
                budget
                    .try_reserve_shared(to, SharedPayloadKey::for_test(n), len as u64, || {
                        Ok::<_, std::convert::Infallible>(vec![n; len])
                    })
                    .expect("charged")
            };
            let silenced = DropFrom::new("quic-send-charged-stalled", &[rig.path.peer_addr()]);

            // The connection's send, with the route up.
            let (done, heard) = oneshot::channel();
            rig.e
                .conn
                .outbound_stream_with_id(StreamId::next(), charge(1), None, Some(done), None)
                .await;

            // A native connection's send: no UDP to fall back on.
            let native = tokio::spawn(super::super::quic_send::send_stream_with(
                rig.route.clone(),
                StreamId::next(),
                charge(2),
                None,
                None,
                None,
                None,
                to,
                rig.e.conn.time_source.clone(),
                false,
                None,
            ));

            // Both are in flight and stalled, well before any deadline:
            // their charges are held.
            rig.path.settle(Duration::from_secs(1)).await;
            assert_eq!(
                budget.node_total(),
                2 * len as u64,
                "held while the streams run"
            );
            assert_eq!(budget.charged_to(to), 2 * len as u64);

            rig.path.settle(Duration::from_secs(10)).await;
            drop(silenced);
            rig.collect_tasks().await;
            assert_eq!(heard.await.unwrap(), StreamSendOutcome::Dropped);
            assert!(native.await.unwrap().is_err(), "the native send failed");
            assert_eq!(budget.node_total(), 0, "both charges came back");
            assert_eq!(budget.charged_to(to), 0);
        },
    );
}

/// A pipe that cannot open reads its stream again from the start for UDP, though
/// the path already took the first chunk from its source.
#[test]
fn a_pipe_that_never_opened_goes_on_udp_from_its_first_byte() {
    run(
        "quic-send-pipe-udp",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let _held = rig.hold_stream_credit().await;
            let id = StreamId::next();
            let payload = bytes_of(2000);
            let source = StreamHandle::new(StreamId::next(), 2000);
            source
                .push_fragment(1, payload.slice(..FRAGMENT_PAYLOAD_SIZE))
                .unwrap();
            source
                .push_fragment(2, payload.slice(FRAGMENT_PAYLOAD_SIZE..))
                .unwrap();
            rig.e
                .conn
                .pipe_stream_to_remote(
                    id,
                    crate::transport::IncomingStream::from(source),
                    None,
                    None,
                )
                .await;
            rig.path.settle(Duration::from_secs(3)).await;
            tokio::task::yield_now().await;
            let udp = rig.udp_data();
            assert_eq!(udp.stream_bytes, payload.to_vec(), "nothing was skipped");
            assert!(udp.stream_ids.iter().all(|sent| *sent == id));
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::NotOpenedUdp), 1);
        },
    );
}

/// A source that fails before its first chunk has nothing to send on any route, so
/// the pipe is `Dropped`, with no UDP stream under the id.
#[test]
fn a_pipe_with_no_first_chunk_is_dropped() {
    run(
        "quic-send-pipe-empty",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let source = StreamHandle::new(StreamId::next(), 2000);
            source.cancel();
            rig.e
                .conn
                .pipe_stream_to_remote(
                    StreamId::next(),
                    crate::transport::IncomingStream::from(source),
                    None,
                    None,
                )
                .await;
            rig.path.settle(Duration::from_secs(1)).await;
            rig.collect_tasks().await;
            assert!(rig.udp_data().ids.is_empty());
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::Dropped), 1);
            assert_eq!(rig.e.conn.telemetry_test_counts.outbound_streams_failed, 1);
        },
    );
}

/// A receiver whose consumer is slow holds its stream credit by design, so most of
/// a sender's shorts cannot open. They go on UDP. The consumer takes a few at a
/// time, which frees credit, and the shorts that then open are acknowledged, so
/// the path stays up for as long as that goes on, past the window. Closing it would
/// drop what the receiver's waiting readers hold. Every message arrives once, by
/// one route or the other, once the consumer catches up.
#[test]
fn shorts_held_back_by_a_slow_consumer_do_not_close_the_path() {
    let limits = QuicPathLimits {
        short_capacity: 1,
        ..QuicPathLimits::DEFAULT
    };
    run("quic-send-slow-consumer", limits, |mut rig| async move {
        let mut sent = 0u32;
        let mut send = async |rig: &mut Rig, count: u32| {
            for _ in 0..count {
                if sent % 32 == 0 {
                    tokio::task::yield_now().await;
                }
                rig.e.conn.send_serialized(message(sent)).await.unwrap();
                sent += 1;
            }
        };
        // Enough to use up the peer's credit, which its readers then hold.
        send(&mut rig, 120).await;
        rig.path.settle(Duration::from_secs(2)).await;
        let mut seen = Vec::new();
        // Every 3 s for 33 s the consumer takes ten, which frees credit
        // (quinn announces it in steps of eight), and a burst follows. A few of
        // the burst open and are acknowledged; at least eight time out at once,
        // so only the acknowledgements keep the path from counting them.
        for _ in 0..11 {
            for _ in 0..10 {
                seen.extend(rig.delivered_shorts());
                rig.path.settle(Duration::from_millis(5)).await;
            }
            rig.path.settle(Duration::from_millis(50)).await;
            send(&mut rig, 2 * STALLED_SENDS_LIMIT + 2).await;
            rig.path.settle(Duration::from_secs(3)).await;
        }
        assert!(
            rig.stats().send_count(SendKind::Short, R::NotOpenedUdp)
                >= u64::from(10 * STALLED_SENDS_LIMIT),
            "many sends could not open"
        );
        assert_eq!(rig.stats().send_event_count(E::StalledClosed), 0);
        assert_eq!(
            rig.stats().send_event_count(E::SuspectEntered),
            0,
            "an acknowledged path is never suspect"
        );
        assert!(rig.route.path().quinn_connection().close_reason().is_none());

        // The consumer catches up. The channel holds one, so each turn lets
        // one waiting reader in.
        for _ in 0..1000 {
            seen.extend(rig.delivered_shorts());
            rig.path.settle(Duration::from_millis(5)).await;
        }
        seen.extend(rig.udp_data().shorts);
        assert_eq!(
            sorted(seen),
            sorted((0..sent).map(message).collect::<Vec<_>>()),
            "each message once"
        );
    });
}

/// A busy relay holds all 48 of its streamed-send permits for long transfers that
/// are being acknowledged. Its other large messages cannot get a permit and go on
/// UDP, and the path stays up, however long that goes on: the path is moving.
#[test]
fn a_busy_relay_whose_transfers_are_acknowledged_keeps_its_path() {
    run(
        "quic-send-busy-relay",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            const PIECES: u32 = 12;
            let total = u64::from(PIECES) * FRAGMENT_PAYLOAD_SIZE as u64;
            let mut sources = Vec::new();
            for _ in 0..STREAMED_SEND_LIMIT {
                let source = StreamHandle::new(StreamId::next(), total);
                source
                    .push_fragment(1, bytes_of(FRAGMENT_PAYLOAD_SIZE))
                    .unwrap();
                rig.e
                    .conn
                    .pipe_stream_to_remote(
                        StreamId::next(),
                        crate::transport::IncomingStream::from(source.clone()),
                        None,
                        None,
                    )
                    .await;
                sources.push(source);
            }
            rig.path.settle(Duration::from_millis(200)).await;
            assert_eq!(rig.route.path().free_stream_slots(), 0, "every permit held");
            // Every 2 s each transfer moves on by a piece, inside its 5 s gap, and is
            // acknowledged; large messages wait for a permit and give up.
            for piece in 2..=PIECES {
                // Eight at once, so they time out together: only the window keeps
                // them from closing the path, since the reset on an acknowledgement
                // comes before the first of them.
                for _ in 0..STALLED_SENDS_LIMIT {
                    rig.e
                        .conn
                        .send_serialized(bytes_of(4000).to_vec())
                        .await
                        .unwrap();
                }
                rig.path.settle(Duration::from_secs(2)).await;
                for source in &sources {
                    source
                        .push_fragment(piece, bytes_of(FRAGMENT_PAYLOAD_SIZE))
                        .unwrap();
                }
            }
            assert!(
                rig.stats()
                    .send_count(SendKind::LargeShort, R::NotOpenedUdp)
                    >= u64::from(STALLED_SENDS_LIMIT),
                "enough timed out to close it if they counted"
            );
            assert_eq!(rig.stats().send_event_count(E::StalledClosed), 0);
            assert_eq!(
                rig.stats().send_event_count(E::SuspectEntered),
                0,
                "an acknowledged path is never suspect"
            );
            assert!(rig.route.path().quinn_connection().close_reason().is_none());
        },
    );
}

/// Permits held by sends waiting for acknowledgements that never come: nothing on
/// the path is acknowledged and every large message times out waiting for a
/// permit. Those timeouts are back-pressure and do not count toward the stall
/// close. The path has a UDP session, so the acknowledgement watch's dark rule
/// counts the close it would make and does not close
/// (`recycle::DARK_CLOSES_WITH_UDP`): past the rule's latest close the path is
/// still up, closed by no rule.
#[test]
fn permits_held_with_nothing_acknowledged_do_not_close_a_path_with_udp() {
    run(
        "quic-send-held-permits",
        // Every permit held needs a peer at the full stream limit.
        QuicPathLimits::FULL_STREAMS,
        |mut rig| async move {
            let silenced = DropFrom::new("quic-send-held-permits", &[rig.path.peer_addr()]);
            for _ in 0..STREAMED_SEND_LIMIT {
                rig.e
                    .conn
                    .outbound_stream_with_id(StreamId::next(), bytes_of(1000), None, None, None)
                    .await;
            }
            rig.path.settle(Duration::from_secs(9)).await;
            assert_eq!(rig.route.path().free_stream_slots(), 0, "every permit held");
            for _ in 0..STALLED_SENDS_LIMIT {
                rig.e
                    .conn
                    .send_serialized(bytes_of(4000).to_vec())
                    .await
                    .unwrap();
            }
            // On a native path the dark rule would have closed by
            // `dark_close_bound` after the silence began, 9 s of which have
            // passed; wait past it.
            rig.path
                .settle(
                    crate::transport::quic::recycle::dark_close_bound(Duration::from_millis(50))
                        + Duration::from_secs(10)
                        - Duration::from_secs(9),
                )
                .await;
            drop(silenced);
            assert_eq!(
                rig.stats()
                    .send_count(SendKind::LargeShort, R::NotOpenedUdp),
                u64::from(STALLED_SENDS_LIMIT)
            );
            assert_eq!(
                rig.stats().send_event_count(E::StalledClosed),
                0,
                "a send that never opened does not count"
            );
            assert!(
                rig.route.path().quinn_connection().close_reason().is_none(),
                "{:?}",
                rig.route.path().quinn_connection().close_reason()
            );
            assert!(
                crate::transport::quic::recycle::stalls_to(rig.path.peer_addr()).is_empty(),
                "no rule closed it"
            );
        },
    );
}

/// Eight streams that open and then stop moving, with nothing acknowledged past the
/// window, close the path, with or without a UDP session. On a path with one the
/// stall close leaves alone only a path the dark rule would already have closed
/// (`recycle::AckWatch::publishing_dark`); here the eighth timeout comes about
/// 16 s into the silence, before the dark rule's close (at the earliest two
/// probe rounds after its 10 s window), so the stall close is made as before.
/// The skip itself is `the_stall_close_leaves_a_path_the_dark_rule_would_have_closed`.
#[test]
fn eight_streams_that_stall_after_opening_close_the_path() {
    for (network, udp_fallback) in [
        ("quic-send-stall-close", false),
        ("quic-send-stall-close-udp", true),
    ] {
        run_with(
            network,
            // The stall count's close, which the acknowledgement watch would
            // otherwise preempt on this dark path (`recycle::AckWatch`). The
            // watch still runs and publishes that the path is dark.
            QuicPathLimits {
                watch_closes: false,
                udp_fallback,
                ..QuicPathLimits::DEFAULT
            },
            QuicPathLimits::DEFAULT,
            move |mut rig| async move {
                let silenced = DropFrom::new(network, &[rig.path.peer_addr()]);
                rig.path.settle(Duration::from_secs(6)).await;
                for _ in 0..STALLED_SENDS_LIMIT {
                    rig.e
                        .conn
                        .outbound_stream_with_id(
                            StreamId::next(),
                            bytes_of(4 * 1024 * 1024),
                            None,
                            None,
                            None,
                        )
                        .await;
                }
                rig.path.settle(Duration::from_secs(10)).await;
                drop(silenced);
                assert_eq!(
                    rig.stats().send_count(SendKind::Stream, R::Dropped),
                    u64::from(STALLED_SENDS_LIMIT),
                    "{network}"
                );
                assert_eq!(
                    rig.stats().send_event_count(E::StalledClosed),
                    1,
                    "{network}"
                );
                assert!(
                    rig.route.path().quinn_connection().close_reason().is_some(),
                    "{network}"
                );
            },
        );
    }
}

/// Every kind of message arrives once when its acknowledgement is lost and the
/// path then closes: none goes again on UDP, and the stream's sender hears
/// `Dropped`, since quinn may not have sent all of it.
#[test]
fn messages_whose_ack_is_lost_arrive_once_and_a_stream_reports_dropped() {
    run(
        "quic-send-lost-acks",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let silenced = DropFrom::new("quic-send-lost-acks", &[rig.path.peer_addr()]);
            let large = bytes_of(4000).to_vec();
            rig.e.conn.send_serialized(large.clone()).await.unwrap();
            let id = StreamId::next();
            let (done, heard) = oneshot::channel();
            let stream_cb_calls = Arc::new(AtomicUsize::new(0));
            let s_calls = Arc::clone(&stream_cb_calls);
            rig.e
                .conn
                .outbound_stream_with_id_observed(
                    id,
                    bytes_of(30_000),
                    None,
                    Some(done),
                    None,
                    Some(Box::new(move |_| {
                        s_calls.fetch_add(1, Ordering::Relaxed);
                    })),
                )
                .await;
            let piped_id = StreamId::next();
            let piped = StreamHandle::new(StreamId::next(), 2000);
            piped
                .push_fragment(1, bytes_of(2000).slice(..FRAGMENT_PAYLOAD_SIZE))
                .unwrap();
            piped
                .push_fragment(2, bytes_of(2000).slice(FRAGMENT_PAYLOAD_SIZE..))
                .unwrap();
            let pipe_cb_calls = Arc::new(AtomicUsize::new(0));
            let p_calls = Arc::clone(&pipe_cb_calls);
            rig.e
                .conn
                .pipe_stream_to_remote_observed(
                    piped_id,
                    crate::transport::IncomingStream::from(piped),
                    None,
                    None,
                    Some(Box::new(move |_| {
                        p_calls.fetch_add(1, Ordering::Relaxed);
                    })),
                )
                .await;
            rig.path.settle(Duration::from_secs(2)).await;
            rig.route
                .path()
                .close(crate::transport::metrics::QuicCloseCode::Downgrade);
            rig.path.settle(Duration::from_millis(100)).await;
            drop(silenced);
            rig.collect_tasks().await;

            assert_eq!(heard.await.unwrap(), StreamSendOutcome::Dropped);
            assert_eq!(
                stream_cb_calls.load(Ordering::Relaxed),
                0,
                "MaybeDelivered QUIC stream must not invoke delivery callback"
            );
            assert_eq!(
                pipe_cb_calls.load(Ordering::Relaxed),
                0,
                "MaybeDelivered QUIC pipe must not invoke delivery callback"
            );
            assert!(rig.udp_data().ids.is_empty(), "nothing went again on UDP");
            for kind in [SendKind::LargeShort, SendKind::Stream, SendKind::Pipe] {
                assert_eq!(
                    rig.stats().send_count(kind, R::MaybeDelivered),
                    1,
                    "{kind:?}"
                );
            }
            assert_eq!(rig.delivered_shorts(), vec![large]);
            let inbound = rig.path.peer_inbound();
            let mut ids = Vec::new();
            while let Ok(arrival) = inbound.streams.try_recv() {
                ids.push(arrival.stream_id);
            }
            ids.sort_by_key(|id| id.0);
            let mut want = vec![id, piped_id];
            want.sort_by_key(|id| id.0);
            assert_eq!(ids, want, "each stream arrived once");
        },
    );
}

/// A pipe whose source fails after part of it was sent gives up: the receiver may
/// hold the id, so it is not read again for UDP.
#[test]
fn a_pipe_that_fails_after_sending_part_gives_up() {
    run(
        "quic-send-pipe-partial",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let source = StreamHandle::new(StreamId::next(), 4000);
            source
                .push_fragment(1, bytes_of(FRAGMENT_PAYLOAD_SIZE))
                .unwrap();
            rig.e
                .conn
                .pipe_stream_to_remote(
                    StreamId::next(),
                    crate::transport::IncomingStream::from(source.clone()),
                    None,
                    None,
                )
                .await;
            rig.path.settle(Duration::from_millis(200)).await;
            // The pipe opened on QUIC with its first chunk: the peer announced it,
            // and nothing has settled yet.
            assert!(
                rig.path.peer_inbound().streams.try_recv().is_ok(),
                "the stream reached the peer before its source failed"
            );
            assert_eq!(rig.stats().send_total(R::Dropped), 0);
            source.cancel();
            rig.path.settle(Duration::from_millis(200)).await;
            rig.collect_tasks().await;
            assert!(rig.udp_data().ids.is_empty());
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::Dropped), 1);
            assert_eq!(rig.e.conn.telemetry_test_counts.outbound_streams_failed, 1);
        },
    );
}

/// A pipe that opened, sent its first chunk and then stopped getting more from
/// its source past the 5 s gap gives up. Its source is alive, so reading it again
/// for UDP would put the first chunk on UDP under an id the receiver may hold.
#[test]
fn a_pipe_that_stalls_after_opening_gives_up() {
    run(
        "quic-send-pipe-stall-open",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let source = StreamHandle::new(StreamId::next(), 4000);
            source
                .push_fragment(1, bytes_of(FRAGMENT_PAYLOAD_SIZE))
                .unwrap();
            rig.e
                .conn
                .pipe_stream_to_remote(
                    StreamId::next(),
                    crate::transport::IncomingStream::from(source.clone()),
                    None,
                    None,
                )
                .await;
            rig.path.settle(Duration::from_millis(200)).await;
            assert!(
                rig.path.peer_inbound().streams.try_recv().is_ok(),
                "the stream reached the peer with its first chunk"
            );
            rig.path.settle(Duration::from_secs(7)).await;
            rig.collect_tasks().await;
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::Dropped), 1);
            assert!(rig.udp_data().ids.is_empty(), "not read again for UDP");
            drop(source);
        },
    );
}

/// With the watch on, a dead path costs new traffic seconds, not a minute:
/// the peer goes silent, a short sent 9 s later times out with nothing
/// acknowledged and makes the path suspect by 15 s, and from then on new
/// shorts go on UDP at once, while the path is still up. The path has a UDP
/// session, so the watch's dark rule does not close it
/// (`recycle::DARK_CLOSES_WITH_UDP`): 100 s into the silence, past the rule's
/// latest close on a native path (`recycle::dark_close_bound`, about 67 s at
/// this round trip), no rule has closed it, the stall count included, and
/// shorts still go on UDP. quinn's idle timeout ends such a path on a node.
#[test]
fn a_dark_path_takes_no_new_data_and_the_watch_does_not_close_it() {
    run(
        "quic-send-suspect-watch-on",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let _silenced = DropFrom::new("quic-send-suspect-watch-on", &[rig.path.peer_addr()]);
            rig.path.settle(Duration::from_secs(9)).await;
            rig.e.conn.send_serialized(message(1)).await.unwrap();
            rig.path.settle(Duration::from_secs(6)).await;
            assert!(rig.route.path().is_suspect(), "suspect by 15 s");
            assert!(
                rig.route.path().quinn_connection().close_reason().is_none(),
                "the path is still up"
            );
            rig.udp_data();
            rig.e.conn.send_serialized(message(2)).await.unwrap();
            rig.path.settle(Duration::from_millis(50)).await;
            assert_eq!(rig.udp_data().shorts, vec![message(2)], "on UDP at once");
            // Shorts keep coming through the silence; each goes on UDP.
            for i in 3..=10u32 {
                rig.path.settle(Duration::from_secs(10)).await;
                rig.e.conn.send_serialized(message(i)).await.unwrap();
            }
            rig.path.settle(Duration::from_secs(5)).await;
            assert!(
                crate::transport::quic::recycle::dark_close_bound(Duration::from_millis(50))
                    < Duration::from_secs(100)
            );
            assert!(
                rig.route.path().quinn_connection().close_reason().is_none(),
                "not closed 100 s into the silence: {:?}",
                rig.route.path().quinn_connection().close_reason()
            );
            assert!(
                crate::transport::quic::recycle::stalls_to(rig.path.peer_addr()).is_empty(),
                "no rule closed it"
            );
            assert_eq!(rig.stats().send_event_count(E::StalledClosed), 0);
            assert_eq!(
                rig.udp_data().shorts,
                (3..=10u32).map(message).collect::<Vec<_>>(),
                "every later short on UDP"
            );
        },
    );
}

/// A path whose sends time out with nothing acknowledged takes no new data: a
/// short queued to it then goes on UDP, though the path is up. Once the peer
/// acknowledges again, data goes on the path again. Across
/// the switch no message is lost or sent twice: the short already on the path
/// stays there (delivered or counted `MaybeDelivered`, never resent on UDP), and
/// each later one goes exactly once.
#[test]
fn a_suspect_path_sends_new_shorts_on_udp_until_it_is_acknowledged() {
    run_with(
        "quic-send-suspect",
        // The route's rule alone: the path is dark for 15 s, and with the
        // watch on `a_dark_path_takes_no_new_data_and_the_watch_does_not_close_it`
        // covers the same with the watch running after it.
        QuicPathLimits {
            watch_closes: false,
            ..QuicPathLimits::DEFAULT
        },
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let silenced = DropFrom::new("quic-send-suspect", &[rig.path.peer_addr()]);
            let mut on_udp: Vec<Vec<u8>> = Vec::new();
            let mut on_path: Vec<Vec<u8>> = Vec::new();
            rig.path.settle(Duration::from_secs(9)).await;
            rig.e.conn.send_serialized(message(1)).await.unwrap();
            // Its 1 s open passes with nothing acknowledged since the path was
            // built 10 s before: a short that opens is held for its 5 s total.
            rig.path.settle(Duration::from_secs(6)).await;
            assert_eq!(rig.stats().send_event_count(E::SuspectEntered), 1);
            assert!(rig.route.path().is_suspect());
            on_udp.extend(rig.udp_data().shorts);
            rig.e.conn.send_serialized(message(2)).await.unwrap();
            rig.path.settle(Duration::from_millis(50)).await;
            let udp = rig.udp_data().shorts;
            assert_eq!(udp, vec![message(2)], "on UDP at once");
            on_udp.extend(udp);
            // A short the worker takes while the path is suspect goes on UDP too.
            rig.route
                .queue_short(message(4))
                .expect("the queue is open");
            rig.path.settle(Duration::from_millis(50)).await;
            let udp = rig.udp_data().shorts;
            assert_eq!(udp, vec![message(4)], "the worker sends it on UDP");
            on_udp.extend(udp);
            assert!(rig.route.path().quinn_connection().close_reason().is_none());

            // The peer acknowledges again (quinn's keepalive, at the latest).
            drop(silenced);
            rig.path.settle(Duration::from_secs(16)).await;
            assert!(!rig.route.path().is_suspect());
            assert_eq!(rig.stats().send_event_count(E::SuspectLeft), 1);
            on_udp.extend(rig.udp_data().shorts);
            on_path.extend(rig.delivered_shorts());
            rig.e.conn.send_serialized(message(3)).await.unwrap();
            rig.path.settle(Duration::from_secs(1)).await;
            let udp = rig.udp_data().shorts;
            assert!(udp.is_empty(), "back on the path");
            on_udp.extend(udp);
            on_path.extend(rig.delivered_shorts());
            assert!(on_path.contains(&message(3)));

            // Nothing lost or sent twice across the switch.
            assert!(
                !on_udp.contains(&message(1)),
                "the short on the path is not resent"
            );
            assert!(
                on_path.contains(&message(1)) || rig.stats().send_total(R::MaybeDelivered) >= 1,
                "the short on the path was delivered or counted as maybe"
            );
            for i in [2, 3, 4] {
                let times = on_udp
                    .iter()
                    .chain(&on_path)
                    .filter(|m| **m == message(i))
                    .count();
                assert_eq!(times, 1, "message {i}: {on_udp:?} {on_path:?}");
            }
        },
    );
}

/// The connection's own route, with no test override: a session whose path is up in
/// shadow takes none of the connection's data. A short, a large message, a stream
/// and a pipe all go on UDP, and the path counts no data send.
#[test]
fn a_session_in_shadow_sends_everything_on_udp() {
    use crate::transport::quic::upgrade::driver::tests::shadow_path;
    crate::transport::quic::upgrade::driver::tests::run_bounded(|| async move {
        let shadow = shadow_path("quic-send-inert").await;
        let mut e = frozen_single();
        let path = Arc::clone(&shadow.path);
        let time = shadow.time.clone();
        let test = async move {
            let shadow = shadow;
            e.conn.quic_path = Some(shadow.state);
            assert!(e.conn.quic_route_for_test.is_none());
            assert!(e.conn.quic_data_route().is_none());
            e.conn.send_serialized(message(1)).await.unwrap();
            e.conn.send_serialized(vec![5u8; 4000]).await.unwrap();
            let id = StreamId::next();
            e.conn
                .outbound_stream_with_id(id, bytes_of(3000), None, None, None)
                .await;
            let piped_id = StreamId::next();
            let piped = StreamHandle::new(StreamId::next(), 1000);
            piped.push_fragment(1, bytes_of(1000)).unwrap();
            e.conn
                .pipe_stream_to_remote(
                    piped_id,
                    crate::transport::IncomingStream::from(piped),
                    None,
                    None,
                )
                .await;
            // The UDP stream tasks run on the connection's clock, which is
            // paused here: they need turns, not time.
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
            let mut shorts = Vec::new();
            let mut stream_ids = Vec::new();
            for message in e.drain_sent() {
                if let SymmetricMessagePayload::ShortMessage { payload } = &message.payload {
                    shorts.push(payload.to_vec());
                } else if let SymmetricMessagePayload::StreamFragment { stream_id, .. } =
                    &message.payload
                {
                    stream_ids.push(*stream_id);
                }
            }
            assert_eq!(shorts, vec![message(1)]);
            assert!(stream_ids.contains(&id), "{stream_ids:?}");
            assert!(stream_ids.contains(&piped_id), "{stream_ids:?}");
            assert!(
                stream_ids.iter().any(|id| !id.is_caller_named()),
                "the large message as a stream of its own"
            );
            for result in [
                R::Sent,
                R::MaybeDelivered,
                R::NotOpenedUdp,
                R::FailedUdp,
                R::Dropped,
            ] {
                assert_eq!(path.stats().send_total(result), 0, "{result:?}");
            }
            drop(e);
        };
        (time, test)
    });
}

/// An upstream that stalls is not the path's doing: eight pipes that time out
/// waiting for a first chunk leave the path up.
#[test]
fn pipes_whose_source_stalls_do_not_close_the_path() {
    run(
        "quic-send-pipe-stall",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let mut sources = Vec::new();
            for _ in 0..8 {
                let source = StreamHandle::new(StreamId::next(), 2000);
                rig.e
                    .conn
                    .pipe_stream_to_remote(
                        StreamId::next(),
                        crate::transport::IncomingStream::from(source.clone()),
                        None,
                        None,
                    )
                    .await;
                sources.push(source);
            }
            rig.path.settle(Duration::from_secs(6)).await;
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::NotOpenedUdp), 8);
            assert_eq!(rig.stats().send_event_count(E::StalledClosed), 0);
            assert!(rig.route.path().quinn_connection().close_reason().is_none());
        },
    );
}

/// A pipe from a QUIC-fed source waits for the source's own gap where the
/// path it pipes into allows it: with both paths slow (800 ms round trips, so
/// 19.2 s gaps), an 8 s gap between two pieces (quinn's retransmit backoff at
/// a high RTT with loss) ends `Sent`, where a UDP-fed source would time out.
/// So does an 8 s wait for the first piece.
#[test]
fn a_pipe_from_a_quic_fed_source_waits_out_a_gap_past_five_seconds() {
    // The downstream path: every datagram takes 400 ms each way, from the
    // handshake on, so its round trip is 800 ms.
    crate::transport::in_memory_socket::set_packet_delivery_callback(
        "quic-send-pipe-quic-gap",
        Some(Arc::new(|_, _, _, _| {
            crate::transport::in_memory_socket::PacketDeliveryDecision::DelayedDelivery(
                Duration::from_millis(400),
            )
        })),
    );
    run(
        "quic-send-pipe-quic-gap",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            assert!(
                rig.route.path().receiver_gap() > Duration::from_secs(8),
                "premise: the downstream receiver waits past 8 s: {:?}",
                rig.route.path().receiver_gap()
            );
            let total = 2 * FRAGMENT_PAYLOAD_SIZE;
            // `mid` has its first piece, `first` has nothing yet. Both come
            // over a slow path too.
            let mid = quic_source_on_path(total, Duration::from_millis(800));
            let first = quic_source_on_path(total, Duration::from_millis(800));
            mid.push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            for source in [&mid, &first] {
                rig.e
                    .conn
                    .pipe_stream_to_remote(
                        StreamId::next(),
                        crate::transport::IncomingStream::from(source.fork()),
                        None,
                        None,
                    )
                    .await;
            }
            rig.path.settle(Duration::from_secs(8)).await;
            mid.push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            for index in 1..=2 {
                first
                    .push_fragment(index, Bytes::from(vec![3u8; FRAGMENT_PAYLOAD_SIZE]))
                    .unwrap();
            }
            rig.path.settle(Duration::from_secs(10)).await;
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::Sent), 2);
            for result in [R::MaybeDelivered, R::NotOpenedUdp, R::FailedUdp, R::Dropped] {
                assert_eq!(
                    rig.stats().send_count(SendKind::Pipe, result),
                    0,
                    "{result:?}"
                );
            }
        },
    );
    crate::transport::in_memory_socket::set_packet_delivery_callback(
        "quic-send-pipe-quic-gap",
        None,
    );
}

/// A slow upstream feeding a fast downstream: the source's path allows a
/// 19.2 s gap, but the receiver downstream gives up after 5 s. The pipe waits
/// on its source no longer than the receiver does, so after an 8 s gap it
/// has given up (`Dropped`, not read again for UDP) and never reports the
/// stream sent, while the receiver's consumer gets an error, not the stream.
#[test]
fn a_pipe_into_a_fast_path_waits_no_longer_than_its_receiver() {
    run(
        "quic-send-pipe-asymmetric",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            assert_eq!(
                rig.route.path().receiver_gap(),
                Duration::from_secs(5),
                "premise: a fast downstream path"
            );
            let total = 2 * FRAGMENT_PAYLOAD_SIZE;
            let source = quic_source_on_path(total, Duration::from_millis(800));
            assert_eq!(
                source.fragment_gap_limit(),
                Duration::from_millis(19_200),
                "premise: a slow upstream path"
            );
            source
                .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            rig.e
                .conn
                .pipe_stream_to_remote(
                    StreamId::next(),
                    crate::transport::IncomingStream::from(source.fork()),
                    None,
                    None,
                )
                .await;
            rig.path.settle(Duration::from_millis(200)).await;
            let arrival = rig
                .path
                .peer_inbound()
                .streams
                .try_recv()
                .expect("the stream reached the receiver with its first piece");
            let assembled = tokio::spawn(async move { arrival.handle.assemble().await });
            rig.path.settle(Duration::from_secs(8)).await;
            source
                .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            rig.path.settle(Duration::from_secs(2)).await;
            rig.collect_tasks().await;
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::Sent), 0);
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::Dropped), 1);
            assert!(rig.udp_data().ids.is_empty(), "not read again for UDP");
            assert!(assembled.is_finished(), "the receiver's consumer ended");
            assert!(
                assembled.await.expect("the consumer task").is_err(),
                "the receiver did not assemble a stream the pipe gave up on"
            );
        },
    );
}

/// Before the first piece arrives, no outbound QUIC stream has been opened yet,
/// so the fast downstream receiver is not running its 5 s inter-fragment timer.
/// A pipe from a slow QUIC-fed source (19.2 s gap) into a fast downstream path
/// (5 s receiver gap) waits up to the source's gap for the first piece (#5643),
/// then opens the outbound stream and delivers the transfer on QUIC.
#[test]
fn a_pipe_from_a_slow_source_into_a_fast_path_waits_for_the_first_piece() {
    run(
        "quic-send-pipe-first-chunk-asymmetric",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            assert_eq!(
                rig.route.path().receiver_gap(),
                Duration::from_secs(5),
                "premise: a fast downstream path"
            );
            let total = 2 * FRAGMENT_PAYLOAD_SIZE;
            let source = quic_source_on_path(total, Duration::from_millis(800));
            assert_eq!(
                source.fragment_gap_limit(),
                Duration::from_millis(19_200),
                "premise: a slow upstream path"
            );
            rig.e
                .conn
                .pipe_stream_to_remote(
                    StreamId::next(),
                    crate::transport::IncomingStream::from(source.fork()),
                    None,
                    None,
                )
                .await;
            // Wait past the fast downstream's 5 s receiver_gap before piece 1 arrives.
            rig.path.settle(Duration::from_secs(8)).await;
            source
                .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            source
                .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            rig.path.settle(Duration::from_secs(2)).await;
            rig.collect_tasks().await;
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::Sent), 1);
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::NotOpenedUdp), 0);
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::Dropped), 0);
            assert!(rig.udp_data().ids.is_empty(), "delivered on QUIC, not UDP");
        },
    );
}

/// A handle as a QUIC path's reader fills it, on a path with round trip `rtt`.
fn quic_source_on_path(total: usize, rtt: Duration) -> StreamHandle {
    use crate::transport::peer_connection::streaming::{PathRtt, QuicSourcePath};
    let handle = StreamHandle::new_quic(StreamId::next(), total as u64);
    handle
        .quic_source()
        .expect("QUIC-fed")
        .set_path(QuicSourcePath {
            rtt: Arc::new(PathRtt::new(rtt)),
            idle: Duration::from_secs(30),
            throttle: None,
        });
    handle
}

/// The same pipe ends as soon as its source's reader stops (here: evicted
/// idle), without waiting out the long gap, and it is the source's doing, so
/// the path stays up.
#[test]
fn a_pipe_from_a_quic_fed_source_ends_when_the_reader_stops() {
    use crate::transport::peer_connection::streaming::QuicSourceEnd;
    run(
        "quic-send-pipe-quic-end",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let total = 2 * FRAGMENT_PAYLOAD_SIZE;
            let source = StreamHandle::new_quic(StreamId::next(), total as u64);
            source
                .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            rig.e
                .conn
                .pipe_stream_to_remote(
                    StreamId::next(),
                    crate::transport::IncomingStream::from(source.fork()),
                    None,
                    None,
                )
                .await;
            rig.path.settle(Duration::from_secs(1)).await;
            assert_eq!(rig.stats().send_total(R::Sent), 0);
            source.end_quic_source(QuicSourceEnd::Idle);
            rig.path.settle(Duration::from_secs(1)).await;
            assert_eq!(rig.stats().send_count(SendKind::Pipe, R::Sent), 0);
            let ended: u64 = [R::FailedUdp, R::Dropped]
                .into_iter()
                .map(|result| rig.stats().send_count(SendKind::Pipe, result))
                .sum();
            assert_eq!(ended, 1, "the pipe ended within 1 s of its reader");
            assert_eq!(rig.stats().send_event_count(E::StalledClosed), 0);
            assert!(rig.route.path().quinn_connection().close_reason().is_none());
        },
    );
}

/// A UDP session that records what the worker hands it.
#[derive(Default)]
struct CollectUdp(std::sync::Mutex<Vec<Vec<u8>>>);

impl crate::transport::quic::upgrade::data_route::UdpShorts for CollectUdp {
    fn send_short(
        &self,
        payload: Vec<u8>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        self.0.lock().unwrap().push(payload);
        Box::pin(std::future::ready(Ok(())))
    }
}

/// On a multi-thread runtime: several tasks queue shorts while another closes the
/// path under them, and then timeouts settle from several threads at once. No
/// message arrives twice, and one is missing only where its send reported
/// `MaybeDelivered` (the end went out, and the close came first). The stall close
/// is counted once however the timeouts race.
#[test]
fn many_tasks_send_while_the_path_closes_and_nothing_goes_twice() {
    use crate::transport::quic::path::{BoundedSend, QuicSendError, SendFailure};
    use crate::transport::quic::upgrade::driver::tests::data_path_on_threads;
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("runtime");
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.block_on(async {
                let _seed = crate::config::GlobalRng::seed_guard(0x5940_E5B6);
                let budget =
                    crate::transport::peer_connection::inbound_budget::SharedInboundBudget::new(
                        1024,
                        1 << 30,
                    );
                let (data, _inbox) = data_channels();
                let mut path = data_path_on_threads("quic-send-threads", budget, data).await;
                let ours = path.ours_handle();
                ours.enable_data();
                let time = path.time.clone();
                let udp = Arc::new(CollectUdp::default());
                let (route, worker) = DataRoute::new(
                    Arc::clone(&ours),
                    PathClock::Virtual(time.clone()),
                    udp.clone(),
                    RouteNote::default(),
                );
                tokio::spawn(worker);
                let overflow = Arc::new(std::sync::Mutex::new(Vec::new()));
                let (senders, overflowed, settler, clock) = (
                    route.clone(),
                    overflow.clone(),
                    Arc::clone(&ours),
                    time.clone(),
                );
                crate::transport::quic::tests::drive_on_threads(
                    &time,
                    Duration::from_secs(120),
                    async move {
                        let mut tasks = Vec::new();
                        for task in 0..4u32 {
                            let route = senders.clone();
                            let overflowed = overflowed.clone();
                            tasks.push(tokio::spawn(async move {
                                for i in 0..60u32 {
                                    if let Err(back) = route.queue_short(message(task * 1000 + i)) {
                                        // `send_serialized` sends it on UDP.
                                        overflowed.lock().unwrap().push(back);
                                    }
                                    tokio::task::yield_now().await;
                                }
                            }));
                        }
                        // The path closes while the senders are still queuing.
                        let closing = Arc::clone(&settler);
                        tasks.push(tokio::spawn(async move {
                            for _ in 0..20 {
                                tokio::task::yield_now().await;
                            }
                            closing.close(crate::transport::metrics::QuicCloseCode::Downgrade);
                        }));
                        for task in tasks {
                            task.await.expect("task");
                        }
                        clock.sleep(Duration::from_secs(3)).await;
                        // Then timeouts from several threads at once, on a path that
                        // has heard nothing for the window: the close is counted once.
                        let now = clock.now_nanos();
                        settler.settle(
                            SendKind::Stream,
                            &BoundedSend::Failed(SendFailure::Error(QuicSendError::Closed)),
                            false,
                            now,
                        );
                        let quiet = now + 11_000_000_000;
                        let mut settles = Vec::new();
                        for _ in 0..2 * STALLED_SENDS_LIMIT {
                            let path = Arc::clone(&settler);
                            settles.push(tokio::spawn(async move {
                                tokio::task::yield_now().await;
                                path.settle(
                                    SendKind::Stream,
                                    &BoundedSend::Failed(SendFailure::TimedOut),
                                    false,
                                    quiet,
                                );
                            }));
                        }
                        for settle in settles {
                            settle.await.expect("settle");
                        }
                    },
                )
                .await;

                let mut seen = udp.0.lock().unwrap().clone();
                seen.extend(overflow.lock().unwrap().iter().cloned());
                let inbound = path.peer_inbound();
                while let Ok(short) = inbound.shorts.try_recv() {
                    seen.push(short.payload().to_vec());
                }
                let mut counts = std::collections::BTreeMap::new();
                for message in &seen {
                    *counts.entry(message.clone()).or_insert(0u32) += 1;
                }
                assert!(counts.values().all(|n| *n == 1), "a message arrived twice");
                let maybe = ours.stats().send_count(SendKind::Short, R::MaybeDelivered);
                let missing = 240 - counts.len() as u64;
                assert!(
                    missing <= maybe,
                    "{missing} missing, {maybe} maybe delivered"
                );
                assert_eq!(ours.stats().send_event_count(E::StalledClosed), 1);
                assert!(ours.quinn_connection().close_reason().is_some());
            })
        }));
        done.send(outcome).ok();
    });
    match finished.recv_timeout(Duration::from_secs(120)) {
        Ok(Ok(())) => {}
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(_) => panic!(
            "the multi-thread test did not finish (a `drive_on_threads:` line above says whether \
             the runtime never went idle or went idle with nothing to wake)"
        ),
    }
}

/// A pacer that grants its first `grant` reservations at once, refuses every
/// one after, and records what is charged to it.
#[derive(Default)]
struct RefusingPacer {
    grant: usize,
    calls: std::sync::atomic::AtomicUsize,
    granted: std::sync::atomic::AtomicUsize,
    charged: std::sync::atomic::AtomicUsize,
}

impl crate::transport::quic::path::pacer::SendPacer for RefusingPacer {
    fn reserve_within(&self, bytes: usize, limit: Duration) -> Result<Duration, Duration> {
        let call = self
            .calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if call < self.grant {
            self.granted
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
            Ok(Duration::ZERO)
        } else {
            Err(limit)
        }
    }

    fn give_back(&self, _bytes: usize) {}

    fn charge(&self, bytes: usize) -> usize {
        self.charged
            .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        bytes
    }

    fn sleep(&self, wait: Duration) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(tokio::time::sleep(wait))
    }
}

/// A Stream and a Short past one packet that the pacer refuses go on UDP, and
/// their bytes are charged to the pacer as debt once UDP has sent them, so the
/// path's next sends wait for them.
#[test]
fn messages_the_pacer_refuses_go_on_udp_and_are_charged_to_it() {
    run(
        "quic-send-paced-udp",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let pacer = Arc::new(RefusingPacer::default());
            rig.route.path().pace_with(pacer.clone());
            let id = StreamId::next();
            let stream = bytes_of(3000);
            rig.e
                .conn
                .outbound_stream_with_id(id, stream.clone(), None, None, None)
                .await;
            let large = bytes_of(4000);
            rig.e.conn.send_serialized(large.to_vec()).await.unwrap();
            rig.path.settle(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            let udp = rig.udp_data();
            assert_eq!(
                udp.stream_bytes.len(),
                stream.len() + large.len(),
                "both went on UDP"
            );
            assert_eq!(rig.stats().send_count(SendKind::Stream, R::NotOpenedUdp), 1);
            assert_eq!(
                rig.stats()
                    .send_count(SendKind::LargeShort, R::NotOpenedUdp),
                1
            );
            assert_eq!(
                pacer.charged.load(std::sync::atomic::Ordering::Relaxed),
                stream.len() + large.len(),
                "every refused byte is charged to the pacer"
            );
        },
    );
}

/// A large stream the path gives up on reports its QUIC attempt as
/// `transfer_failed` with its detail before going on UDP, so the time spent
/// failing on QUIC is not lost; the UDP send then completes under the same
/// id. A small one that falls back reports no failure.
#[test]
fn a_large_fallback_reports_its_quic_attempt_first() {
    run(
        "quic-send-large-fallback",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            use crate::tracing::{QuicTransferDetail, QuicTransferSide, TransferDirection};
            rig.route
                .path()
                .pace_with(Arc::new(RefusingPacer::default()));
            let (large, small) = (StreamId::next(), StreamId::next());
            for (id, len) in [
                (large, QuicTransferDetail::MIN_BYTES as usize),
                (small, 3000),
            ] {
                rig.e
                    .conn
                    .outbound_stream_with_id(id, bytes_of(len), None, None, None)
                    .await;
            }
            rig.path.settle(Duration::from_secs(5)).await;
            rig.collect_tasks().await;
            let failed = crate::transport::metrics::failed_reports_of(large.0 as u64);
            assert_eq!(failed.len(), 1, "{failed:?}");
            let report = &failed[0];
            assert_eq!(report.direction, TransferDirection::Send);
            assert!(report.fell_back_to_udp, "{report:?}");
            assert!(report.sent_packets.is_some() && report.lost_packets.is_some());
            assert!(matches!(
                report.quic.as_ref().expect("a detail").side,
                QuicTransferSide::Send(_)
            ));
            assert_eq!(
                rig.udp_data().stream_bytes.len(),
                QuicTransferDetail::MIN_BYTES as usize + 3000,
                "both went on UDP"
            );
            assert!(
                crate::transport::metrics::failed_reports_of(small.0 as u64).is_empty(),
                "a small fallback reports no failure"
            );
        },
    );
}

/// A Short past one packet that the pacer refuses after its stream opened is
/// reset and goes on UDP whole, and the whole message is charged to the
/// pacer: UDP put all of it on the wire, on top of what the QUIC writes before
/// the refusal already paid.
#[test]
fn a_large_short_the_pacer_refuses_after_opening_is_charged_in_full() {
    run(
        "quic-send-paced-open",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            // The header and the first write go; the next write is refused.
            let pacer = Arc::new(RefusingPacer {
                grant: 2,
                ..RefusingPacer::default()
            });
            rig.route.path().pace_with(pacer.clone());
            let large = bytes_of(4000);
            rig.e.conn.send_serialized(large.to_vec()).await.unwrap();
            rig.path.settle(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            let udp = rig.udp_data();
            assert_eq!(udp.stream_bytes, large.to_vec(), "it went on UDP whole");
            assert_eq!(
                rig.stats().send_count(SendKind::LargeShort, R::FailedUdp),
                1
            );
            let granted = pacer.granted.load(std::sync::atomic::Ordering::Relaxed);
            assert!(
                granted > crate::transport::quic::framing::HEADER_LEN,
                "a payload write was made on QUIC"
            );
            assert_eq!(
                pacer.charged.load(std::sync::atomic::Ordering::Relaxed),
                large.len()
            );
        },
    );
}

/// A message the pacer refused whose UDP send then fails leaves no debt: the
/// pacer is charged only for what UDP sent.
#[test]
fn a_fallback_that_fails_on_udp_leaves_no_debt() {
    run(
        "quic-send-paced-udp-fails",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let pacer = Arc::new(RefusingPacer::default());
            rig.route.path().pace_with(pacer.clone());
            rig.e
                .fail_sends
                .store(true, std::sync::atomic::Ordering::Relaxed);
            rig.e
                .conn
                .outbound_stream_with_id(StreamId::next(), bytes_of(3000), None, None, None)
                .await;
            rig.path.settle(Duration::from_secs(1)).await;
            assert_eq!(rig.stats().send_count(SendKind::Stream, R::NotOpenedUdp), 1);
            assert_eq!(
                pacer.charged.load(std::sync::atomic::Ordering::Relaxed),
                0,
                "nothing went out, so nothing is owed"
            );
        },
    );
}

/// A pipe that ends `sent` or `dropped` is counted by what fed its inbound
/// stream (`quic_pipe_source_*`), a dropped one by cause (`quic_pipe_dropped_*`),
/// and its transfer start and end are reported as a QUIC transfer: a QUIC-fed pipe sent
/// whole; a UDP-fed one whose source fails (`source_error`); a QUIC-fed one
/// whose source stops past the 5 s gap (`source_stall_timeout`); and a UDP-fed
/// one whose path closes under it (`own_path`).
#[test]
fn pipe_ends_are_counted_by_source_and_cause() {
    use crate::tracing::TransferTransport;
    use crate::transport::metrics::QuicDataCounters;
    #[derive(Clone, Copy, Debug)]
    enum Case {
        QuicFedSent,
        UdpFedSourceError,
        QuicFedStall,
        NativePreOpenStall,
        UdpFedPathClosed,
    }
    for (network, case, source, dropped, end) in [
        (
            "quic-send-pipe-attr-sent",
            Case::QuicFedSent,
            [1, 0, 0, 0],
            [0, 0, 0],
            "transfer_completed",
        ),
        (
            "quic-send-pipe-attr-source",
            Case::UdpFedSourceError,
            [0, 0, 0, 1],
            [1, 0, 0],
            "transfer_failed",
        ),
        (
            "quic-send-pipe-attr-stall",
            Case::QuicFedStall,
            [0, 1, 0, 0],
            [0, 1, 0],
            "transfer_failed",
        ),
        (
            "quic-send-pipe-attr-native-pre-open-stall",
            Case::NativePreOpenStall,
            [0, 1, 0, 0],
            [0, 1, 0],
            "transfer_failed",
        ),
        (
            "quic-send-pipe-attr-path",
            Case::UdpFedPathClosed,
            [0, 0, 0, 1],
            [0, 0, 1],
            "transfer_failed",
        ),
    ] {
        let node: &'static QuicDataCounters = Box::leak(Box::new(QuicDataCounters::new()));
        run_with(
            network,
            QuicPathLimits {
                counters: Some(node),
                udp_fallback: !matches!(case, Case::NativePreOpenStall),
                ..QuicPathLimits::DEFAULT
            },
            QuicPathLimits::DEFAULT,
            move |mut rig| async move {
                let total = 2 * FRAGMENT_PAYLOAD_SIZE as u64;
                let handle = match case {
                    Case::QuicFedSent | Case::QuicFedStall | Case::NativePreOpenStall => {
                        StreamHandle::new_quic(StreamId::next(), total)
                    }
                    Case::UdpFedSourceError | Case::UdpFedPathClosed => {
                        StreamHandle::new(StreamId::next(), total)
                    }
                };
                if !matches!(case, Case::NativePreOpenStall) {
                    handle
                        .push_fragment(1, bytes_of(FRAGMENT_PAYLOAD_SIZE))
                        .unwrap();
                }
                if matches!(case, Case::QuicFedSent) {
                    handle
                        .push_fragment(2, bytes_of(FRAGMENT_PAYLOAD_SIZE))
                        .unwrap();
                }
                let piped_id = StreamId::next();
                rig.e
                    .conn
                    .pipe_stream_to_remote(
                        piped_id,
                        crate::transport::IncomingStream::from(handle.clone()),
                        None,
                        None,
                    )
                    .await;
                rig.path.settle(Duration::from_millis(200)).await;
                match case {
                    Case::QuicFedSent => {}
                    Case::UdpFedSourceError => handle.cancel(),
                    Case::QuicFedStall | Case::NativePreOpenStall => {
                        rig.path.settle(Duration::from_secs(7)).await
                    }
                    Case::UdpFedPathClosed => {
                        rig.route
                            .path()
                            .close(crate::transport::metrics::QuicCloseCode::Downgrade);
                        rig.path.settle(Duration::from_millis(100)).await;
                        handle
                            .push_fragment(2, bytes_of(FRAGMENT_PAYLOAD_SIZE))
                            .unwrap();
                    }
                }
                rig.path.settle(Duration::from_millis(500)).await;
                rig.collect_tasks().await;
                let snapshot = node.snapshot(false);
                assert_eq!(snapshot.pipe_source, source, "{case:?}");
                assert_eq!(snapshot.pipe_dropped, dropped, "{case:?}");
                assert_eq!(
                    crate::transport::metrics::transfer_events_of(piped_id.0 as u64),
                    [
                        ("transfer_started", TransferTransport::Quic),
                        (end, TransferTransport::Quic)
                    ],
                    "{case:?}"
                );
            },
        );
    }
}

/// A stream sent on the path reports the path's congestion figures in its
/// `transfer_completed`: quinn's smoothed RTT, minimum RTT and window, and the
/// packets the path sent and lost while the transfer ran (#6183: these were
/// all null on QUIC).
#[test]
fn a_completed_quic_transfer_reports_the_paths_figures() {
    run(
        "quic-send-completed-figures",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let sid = StreamId::next();
            let total = 3 * FRAGMENT_PAYLOAD_SIZE;
            rig.e
                .conn
                .outbound_stream_with_id(sid, bytes_of(total), None, None, None)
                .await;
            rig.path.settle(Duration::from_secs(1)).await;
            rig.collect_tasks().await;
            let figures = crate::transport::metrics::completed_figures_of(sid.0 as u64);
            let [figures] = figures.as_slice() else {
                panic!("one completed event, got {figures:?}");
            };
            let stats = rig.route.path().figures().expect("quinn is sound");
            assert!(figures.final_srtt_ms.is_some(), "{figures:?}");
            assert!(
                figures.final_cwnd_bytes.is_some_and(|w| w > 0),
                "{figures:?}"
            );
            let min = figures.min_rtt_ms.expect("quinn has a minimum RTT");
            assert!(
                u128::from(min) <= stats.srtt.as_millis() + 1,
                "{figures:?} {stats:?}"
            );
            let sent = figures.sent_packets.expect("sent while it ran");
            assert!(sent >= 3, "at least one packet a fragment: {figures:?}");
            assert_eq!(figures.lost_packets, Some(0), "a clean link loses nothing");
        },
    );
}

/// A large stream (at least `QuicTransferDetail::MIN_BYTES`, here exactly
/// that) is reported at BOTH ends of the hop with the detail that says why it
/// took the time it did: the operation it carries (from its metadata) and the
/// far end's key at both; the controller and the connection's
/// acknowledgement and window figures at the sender only; the receiver's own
/// gaps at the receiver only. A stream one byte smaller gets no detail and
/// no receive-side event, so the event volume of small transfers does not
/// change.
#[test]
fn a_large_quic_transfer_is_reported_at_both_ends_with_its_detail() {
    run(
        "quic-send-large-detail",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            use crate::message::{NetMessage, NetMessageV1, Transaction};
            use crate::tracing::{QuicTransferDetail, QuicTransferSide, TransferDirection};
            let tx = Transaction::new::<crate::operations::get::GetMsg>();
            let metadata = Bytes::from(
                bincode::serialize(&NetMessage::V1(NetMessageV1::Aborted(tx))).expect("serializes"),
            );
            let large = StreamId::next();
            let total = QuicTransferDetail::MIN_BYTES as usize;
            rig.e
                .conn
                .outbound_stream_with_id(large, bytes_of(total), Some(metadata), None, None)
                .await;
            let small = StreamId::next();
            rig.e
                .conn
                .outbound_stream_with_id(small, bytes_of(total - 1), None, None, None)
                .await;
            rig.path.settle(Duration::from_secs(5)).await;
            rig.collect_tasks().await;

            let events = crate::transport::metrics::completed_figures_of(large.0 as u64);
            let send = events
                .iter()
                .find(|e| e.direction == TransferDirection::Send)
                .unwrap_or_else(|| panic!("a send event: {events:?}"));
            let receive = events
                .iter()
                .find(|e| e.direction == TransferDirection::Receive)
                .unwrap_or_else(|| panic!("a receive event: {events:?}"));
            assert_eq!(events.len(), 2, "{events:?}");
            for event in [send, receive] {
                let detail = event.quic.as_ref().expect("a large transfer has a detail");
                assert_eq!(detail.tx_id, Some(tx), "the operation from the metadata");
                assert!(detail.peer_key.is_some(), "{detail:?}");
                assert_eq!(detail.concurrent_peak, 0, "alone: {detail:?}");
            }
            let detail = send.quic.as_ref().expect("detail");
            let QuicTransferSide::Send(sent) = &detail.side else {
                panic!("the sender reports its own direction: {detail:?}");
            };
            assert_eq!(sent.controller, "cubic_gate", "{sent:?}");
            assert_eq!(sent.gate_verdicts.len(), 6, "every verdict: {sent:?}");
            assert!(sent.cwnd_end > 0, "{sent:?}");
            assert!(sent.source_wait_ms.is_none(), "not a pipe: {sent:?}");
            assert!(send.final_cwnd_bytes.is_some() && send.sent_packets.is_some());
            let detail = receive.quic.as_ref().expect("detail");
            let QuicTransferSide::Receive(received) = &detail.side else {
                panic!("the receiver reports its own direction: {detail:?}");
            };
            assert!(
                received.longest_gap_ms.is_some(),
                "a multi-read stream has a gap: {received:?}"
            );
            assert_eq!(
                (
                    receive.final_cwnd_bytes,
                    receive.lost_packets,
                    receive.sent_packets
                ),
                (None, None, None),
                "a receive reports none of our sending figures"
            );
            assert!(
                sent.ack_batches > 0 && sent.acked_packets >= 4,
                "the sender heard acknowledgements while it sent: {sent:?}"
            );
            let (low, mean) = (
                sent.cwnd_min.expect("a batch came"),
                sent.cwnd_mean.expect("mean"),
            );
            assert!(low <= mean, "{sent:?}");
            assert!(
                sent.congestion_limited_batches <= sent.ack_batches,
                "{sent:?}"
            );

            let small = crate::transport::metrics::completed_figures_of(small.0 as u64);
            let [only] = small.as_slice() else {
                panic!("a small stream emits only its send event: {small:?}");
            };
            assert_eq!(only.direction, TransferDirection::Send);
            assert!(
                only.quic.is_none(),
                "no detail below the threshold: {only:?}"
            );
        },
    );
}

fn receive_packets(
    reports: &[crate::transport::metrics::FailedReport],
) -> (Option<u64>, Option<u64>) {
    let receive = reports
        .iter()
        .find(|r| r.direction == crate::tracing::TransferDirection::Receive)
        .expect("a receive report");
    (receive.lost_packets, receive.sent_packets)
}

/// Push fragments `from..` of a QUIC-fed handle of `total` bytes: every
/// fragment full but the last.
fn push_fragments_from(handle: &StreamHandle, total: u64, from: u32) {
    let size = FRAGMENT_PAYLOAD_SIZE as u64;
    let count = total.div_ceil(size) as u32;
    for number in from..=count {
        let start = u64::from(number - 1) * size;
        let len = (total - start).min(size) as usize;
        handle.push_fragment(number, bytes_of(len)).unwrap();
    }
}

/// A large relay pipe whose inbound stream pauses for two seconds reports
/// that wait at both ends of the outbound hop: as `source_wait_ms` on the
/// sender's event, and as `longest_gap_ms` on the receiver's, which saw no
/// bytes for that long. The sender's transfer slot and window watch are
/// released when it ends.
#[test]
fn a_large_pipe_reports_its_source_wait_at_both_ends() {
    run(
        "quic-send-large-pipe-wait",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            use crate::tracing::{QuicTransferDetail, QuicTransferSide, TransferDirection};
            let total = QuicTransferDetail::MIN_BYTES;
            // Only the first fragment now; the rest after the pause.
            let handle = StreamHandle::new_quic(StreamId::next(), total);
            handle
                .push_fragment(1, bytes_of(FRAGMENT_PAYLOAD_SIZE))
                .unwrap();
            let piped = StreamId::next();
            // Timed on the path's virtual clock (the rig's connection runs
            // on real time, which `settle` does not move), and with no UDP
            // fallback, as on a native path.
            let pipe = tokio::spawn(super::super::quic_send::pipe_stream_with(
                rig.route.clone(),
                piped,
                crate::transport::IncomingStream::from(handle.clone()),
                None,
                None,
                None,
                "192.0.2.1:31337".parse().unwrap(),
                rig.path.time.clone(),
                None,
            ));
            rig.path.settle(Duration::from_secs(2)).await;
            push_fragments_from(&handle, total, 2);
            rig.path.settle(Duration::from_secs(3)).await;
            assert!(pipe.await.expect("pipe task").is_ok());
            rig.collect_tasks().await;

            let events = crate::transport::metrics::completed_figures_of(piped.0 as u64);
            assert_eq!(events.len(), 2, "{events:?}");
            let side = |direction| {
                let event = events
                    .iter()
                    .find(|e| e.direction == direction)
                    .unwrap_or_else(|| panic!("{direction:?}: {events:?}"));
                event.quic.as_ref().expect("a detail").side.clone()
            };
            let QuicTransferSide::Send(sent) = side(TransferDirection::Send) else {
                panic!("send side");
            };
            let wait = sent.source_wait_ms.expect("a pipe reports its source wait");
            assert!(wait >= 1_500, "waited about 2 s on its source: {sent:?}");
            let QuicTransferSide::Receive(received) = side(TransferDirection::Receive) else {
                panic!("receive side");
            };
            let gap = received.longest_gap_ms.expect("a gap");
            assert!(gap >= 1_500, "no bytes for about 2 s: {received:?}");
            let figures = rig.route.path().figures_source();
            assert_eq!(figures.live_transfers(), 0);
            assert_eq!(figures.window_watchers(), Some(0));
        },
    );
}

/// A large pipe whose inbound stream stops past the gap fails, and BOTH
/// ends report it with the detail up to the failure: the sender its source
/// wait, the receiver (whose stream the sender reset) the bytes it got and
/// why it ended. The sender's slot and window watch are released.
#[test]
fn a_failed_large_transfer_is_reported_at_both_ends_with_its_detail() {
    run(
        "quic-send-large-pipe-fail",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            use crate::tracing::{QuicTransferDetail, QuicTransferSide, TransferDirection};
            let total = QuicTransferDetail::MIN_BYTES;
            let handle = StreamHandle::new_quic(StreamId::next(), total);
            handle
                .push_fragment(1, bytes_of(FRAGMENT_PAYLOAD_SIZE))
                .unwrap();
            let piped = StreamId::next();
            // Timed on the path's virtual clock (the rig's connection runs
            // on real time, which `settle` does not move), and with no UDP
            // fallback, as on a native path.
            let pipe = tokio::spawn(super::super::quic_send::pipe_stream_with(
                rig.route.clone(),
                piped,
                crate::transport::IncomingStream::from(handle.clone()),
                None,
                None,
                None,
                "192.0.2.1:31337".parse().unwrap(),
                rig.path.time.clone(),
                None,
            ));
            rig.path.settle(Duration::from_secs(8)).await;
            assert!(pipe.await.expect("pipe task").is_err(), "the pipe failed");
            rig.collect_tasks().await;

            assert!(
                crate::transport::metrics::completed_figures_of(piped.0 as u64).is_empty(),
                "nothing completed"
            );
            let reports = crate::transport::metrics::failed_reports_of(piped.0 as u64);
            assert_eq!(reports.len(), 2, "{reports:?}");
            let report = |direction| {
                reports
                    .iter()
                    .find(|r| r.direction == direction)
                    .unwrap_or_else(|| panic!("{direction:?}: {reports:?}"))
            };
            let send = report(TransferDirection::Send);
            assert!(!send.fell_back_to_udp, "{send:?}");
            let QuicTransferSide::Send(sent) = &send.quic.as_ref().expect("detail").side else {
                panic!("send side: {send:?}");
            };
            assert!(
                sent.source_wait_ms.is_some_and(|wait| wait >= 4_000),
                "stalled on its source: {sent:?}"
            );
            assert!(
                send.sent_packets.is_some_and(|sent| sent > 0) && send.lost_packets.is_some(),
                "a send failure carries its packets: {send:?}"
            );
            assert_eq!(
                receive_packets(&reports),
                (None, None),
                "a receive carries none"
            );
            let receive = report(TransferDirection::Receive);
            let QuicTransferSide::Receive(_) = &receive.quic.as_ref().expect("detail").side else {
                panic!("receive side: {receive:?}");
            };
            assert!(
                receive.bytes_transferred > 0 && receive.bytes_transferred < total,
                "{receive:?}"
            );
            assert!(receive.reason.starts_with("QUIC receive: "), "{receive:?}");
            let figures = rig.route.path().figures_source();
            assert_eq!(figures.live_transfers(), 0);
            assert_eq!(figures.window_watchers(), Some(0));
        },
    );
}

/// A large compressed stream (`StreamZstd`, at least `MIN_BYTES` on the wire)
/// is reported by its receiver too: the zstd reader emits the same event as
/// the plain one.
#[test]
fn a_large_zstd_stream_is_reported_at_both_ends() {
    run(
        "quic-send-large-zstd",
        QuicPathLimits::DEFAULT,
        |rig| async move {
            use crate::tracing::{QuicTransferSide, TransferDirection};
            // Four bits of noise a byte: zstd roughly halves it, so 640 KiB
            // stays well above 256 KiB on the wire.
            let mut state = 0x2545_f491_u32;
            let raw: Bytes = (0..640 * 1024)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 17;
                    state ^= state << 5;
                    (state & 0x0f) as u8
                })
                .collect::<Vec<u8>>()
                .into();
            let before = crate::transport::wire_compression::wire_zstd_stats();
            let sid = StreamId::next();
            let udp = rig.e.conn.udp_stream_sender();
            let task = tokio::spawn(super::super::quic_send::send_stream_on_path(
                rig.route.clone(),
                sid,
                raw,
                None,
                None,
                None,
                udp,
                true,
                None,
            ));
            rig.path.settle(Duration::from_secs(5)).await;
            assert!(task.await.expect("send task").is_ok());
            let after = crate::transport::wire_compression::wire_zstd_stats();
            assert!(
                after.frames_compressed > before.frames_compressed,
                "sent zstd"
            );
            let events = crate::transport::metrics::completed_figures_of(sid.0 as u64);
            let receive = events
                .iter()
                .find(|e| e.direction == TransferDirection::Receive)
                .unwrap_or_else(|| panic!("a receive event: {events:?}"));
            let detail = receive.quic.as_ref().expect("a large stream has a detail");
            assert!(
                matches!(detail.side, QuicTransferSide::Receive(_)),
                "{detail:?}"
            );
        },
    );
}

/// Over a link that gains 40 ms each way after the handshake, the detail's
/// smoothed RTT at the end is the link's (about 80 ms, not the zero a
/// delay-free rig reads), while its minimum RTT stays the connection's
/// lifetime minimum, from before the delay: quinn never forgets it.
#[test]
fn a_large_transfer_over_a_delayed_link_reports_its_rtt() {
    use crate::transport::in_memory_socket::{
        PacketDeliveryDecision, set_packet_delivery_callback,
    };
    const NETWORK: &str = "quic-send-large-delay";
    run(NETWORK, QuicPathLimits::DEFAULT, |mut rig| async move {
        use crate::tracing::{QuicTransferDetail, TransferDirection};
        set_packet_delivery_callback(
            NETWORK,
            Some(Arc::new(|_: &str, _, _, _: &[u8]| {
                PacketDeliveryDecision::DelayedDelivery(Duration::from_millis(40))
            })),
        );
        let sid = StreamId::next();
        rig.e
            .conn
            .outbound_stream_with_id(
                sid,
                bytes_of(QuicTransferDetail::MIN_BYTES as usize),
                None,
                None,
                None,
            )
            .await;
        rig.path.settle(Duration::from_secs(10)).await;
        rig.collect_tasks().await;
        set_packet_delivery_callback(NETWORK, None);
        let events = crate::transport::metrics::completed_figures_of(sid.0 as u64);
        let send = events
            .iter()
            .find(|e| e.direction == TransferDirection::Send)
            .unwrap_or_else(|| panic!("a send event: {events:?}"));
        let detail = send.quic.as_ref().expect("detail");
        assert_eq!(detail.srtt_start_ms, 0, "before the delay: {detail:?}");
        assert!(
            (70..=200).contains(&detail.srtt_end_ms),
            "smoothed RTT about 80 ms: {detail:?}"
        );
        assert_eq!(
            (detail.min_rtt_start_ms, detail.min_rtt_end_ms),
            (0, 0),
            "the lifetime minimum, from before the delay: {detail:?}"
        );
    });
}

#[test]
fn stream_zstd_delivers_on_quic_and_falls_back_uncompressed_to_udp() {
    // 1. Live QUIC path with allow_zstd = true delivers compressed payload cleanly.
    run(
        "qs-zstd-quic",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let raw = Bytes::from(b"quic-send-zstd-compressible-stream-body\n".repeat(1024));
            let before = crate::transport::wire_compression::wire_zstd_stats();
            let sid = StreamId::next();
            let (done_tx, done_rx) = oneshot::channel();
            let quic_delivered = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let quic_calls = Arc::new(AtomicUsize::new(0));
            let qd = Arc::clone(&quic_delivered);
            let qc = Arc::clone(&quic_calls);
            let udp = rig.e.conn.udp_stream_sender();
            let task = tokio::spawn(super::super::quic_send::send_stream_on_path(
                rig.route.clone(),
                sid,
                raw.clone(),
                None,
                Some(done_tx),
                None,
                udp,
                true,
                Some(Box::new(move |n| {
                    qd.fetch_add(n, Ordering::Relaxed);
                    qc.fetch_add(1, Ordering::Release);
                })),
            ));
            rig.path.settle(Duration::from_millis(500)).await;
            assert!(task.await.expect("send task").is_ok());
            assert_eq!(done_rx.await.unwrap(), StreamSendOutcome::Delivered);
            assert_eq!(quic_calls.load(Ordering::Acquire), 1);
            let delivered = quic_delivered.load(Ordering::Relaxed);
            assert!(
                delivered > 0 && delivered < raw.len() as u64,
                "upgraded QUIC zstd stream callback must report post-zstd wire bytes in (0, {}), got {delivered}",
                raw.len()
            );
            let after = crate::transport::wire_compression::wire_zstd_stats();
            assert!(
                after.frames_compressed > before.frames_compressed,
                "allow_zstd=true must actually compress and send StreamZstd"
            );
            let arrival = rig
                .path
                .peer_inbound()
                .streams
                .try_recv()
                .expect("quic arrival");
            assert_eq!(arrival.stream_id, sid);
            assert_eq!(
                arrival.handle.try_assemble().expect("assembled").as_slice(),
                raw.as_ref()
            );
            // Zero UDP stream bytes carried this transfer.
            assert!(rig.udp_data().stream_bytes.is_empty());
        },
    );

    // 2. Stalled QUIC path (NotOpened -> SendOnUdp) falls back to UDP with the
    // ORIGINAL uncompressed payload, not the StreamZstd bytes.
    run(
        "qs-zstd-udp-fallback",
        QuicPathLimits::DEFAULT,
        |mut rig| async move {
            let _held = rig.hold_stream_credit().await;
            let raw = Bytes::from(b"quic-send-zstd-udp-fallback-body\n".repeat(128));
            let sid = StreamId::next();
            let (done_tx, done_rx) = oneshot::channel();
            let fallback_delivered = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let fallback_calls = Arc::new(AtomicUsize::new(0));
            let fd = Arc::clone(&fallback_delivered);
            let fc = Arc::clone(&fallback_calls);
            let udp = rig.e.conn.udp_stream_sender();
            let task = tokio::spawn(super::super::quic_send::send_stream_on_path(
                rig.route.clone(),
                sid,
                raw.clone(),
                None,
                Some(done_tx),
                None,
                udp,
                true,
                Some(Box::new(move |n| {
                    fd.fetch_add(n, Ordering::Relaxed);
                    fc.fetch_add(1, Ordering::Release);
                })),
            ));
            rig.path.settle(Duration::from_secs(3)).await;
            tokio::task::yield_now().await;
            assert!(task.await.expect("send task").is_ok());
            assert_eq!(fallback_calls.load(Ordering::Acquire), 1);
            assert_eq!(
                fallback_delivered.load(Ordering::Relaxed),
                raw.len() as u64,
                "QUIC-to-UDP fallback callback must report uncompressed UDP bytes once"
            );
            let udp_sent = rig.udp_data();
            assert!(udp_sent.stream_ids.iter().all(|sent| *sent == sid));
            assert_eq!(
                udp_sent.stream_bytes,
                raw.to_vec(),
                "UDP fallback must carry original uncompressed bytes, not StreamZstd wire bytes"
            );
            assert_eq!(done_rx.await.unwrap(), StreamSendOutcome::Delivered);
            assert_eq!(rig.stats().send_count(SendKind::Stream, R::NotOpenedUdp), 1);
            while let Ok(arr) = rig.path.peer_inbound().streams.try_recv() {
                assert_ne!(
                    arr.stream_id, sid,
                    "stalled QUIC path must not receive the stream"
                );
            }
        },
    );
}

/// The connection's `RealTime` does not move under this rig (#6804): a stall
/// of the test thread, here a blocking sleep, passes no time on it, so none of
/// its timers (retransmission, acks, idle) can come due because the machine
/// is loaded.
#[test]
fn the_connections_clock_does_not_move_when_the_test_thread_stalls() {
    run(
        "quic-send-frozen-clock",
        QuicPathLimits::DEFAULT,
        |rig| async move {
            let before = rig.e.clock.now_nanos();
            std::thread::sleep(Duration::from_millis(20));
            assert_eq!(rig.e.clock.now_nanos(), before);
        },
    );
}
