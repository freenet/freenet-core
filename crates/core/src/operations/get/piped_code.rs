//! The contract code of a code-hash GET stream this relay piped upstream
//! (#6606).
//!
//! A relay pipes a `ResponseCodeHashStreaming` body upstream as it arrives
//! instead of assembling it first, so it forwards no code: the upstream asks
//! for the code (`FetchCode`) once the body is in. The relay fetches the code
//! for its own copy from the downstream that sent the body, at about the same
//! time, and publishes that fetch's reply here as soon as it arrives: the code
//! itself when it came inline, or the incoming code stream. The `FetchCode`
//! responder answers a local miss from the slot: it sends inline code as
//! usual, or pipes a fork of the stream. A fork shares the stream's buffer and
//! replays it from the start, so a hop adds about one round trip rather than a
//! whole code transfer, however many relays the GET crossed.
//!
//! A slot is keyed by (code hash, upstream address): it answers only the peer
//! the body was piped to. The responder never fetches anything itself, so a
//! `FetchCode` cannot make this node send a request of its own.
//!
//! A slot serves ONE `FetchCode`, as one piped body is followed by one code
//! request. A requester repeating `FetchCode` (under fresh transaction ids)
//! therefore cannot make the relay pipe the same code stream to it many times.
//! Inline code is preferred over a stream when both are on offer. A streamed
//! code is forwarded before anyone has checked it against the code hash (the
//! requester checks it), so a downstream that streams the wrong code fails
//! the one GET whose `FetchCode` takes that slot: the GET it answered, or
//! another GET from the same upstream for the same code hash through this
//! relay at the same time. The relay marks the slot `Unavailable` as soon as
//! its own assembly or hash check fails, so later requests skip it.
//!
//! Bound: a slot lives exactly as long as the relay driver that opened it,
//! which holds a relay admission permit (`relay_admission`, 4096 per node),
//! and at most [`MAX_SLOTS_PER_KEY`] are kept per key. A fork handed to the
//! responder keeps the code stream's buffer (at most `MAX_MODULE_BYTES`) alive
//! until its pipe ends, which can be after the driver ended; with one serve
//! per slot that is at most one extra buffer per piped GET.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use dashmap::DashMap;
use freenet_stdlib::prelude::{CodeHash, ContractCode};
use tokio::sync::watch;

/// Most concurrent piped GETs kept per (code hash, upstream). The same
/// upstream asking for several contracts that share one code (River rooms,
/// for example) through this relay at once opens one slot per GET; any one
/// of them can answer. Past this the oldest is no longer offered.
const MAX_SLOTS_PER_KEY: usize = 8;

/// What a slot holds.
#[derive(Clone, Debug)]
pub(crate) enum PipedCode {
    /// The relay has not yet received a reply to its own code fetch.
    Pending,
    /// The code, received inline or held locally. Hash-verified.
    Inline(Arc<ContractCode<'static>>),
    /// The code stream the relay is receiving. Its declared size was checked
    /// against `MAX_MODULE_BYTES`; the bytes are verified by whoever
    /// assembles them.
    Stream {
        stream: crate::transport::IncomingStream,
        total_size: u64,
    },
    /// The relay will not get the code: the fetch failed, the body was
    /// unusable, or the driver ended.
    Unavailable,
}

impl PipedCode {
    fn is_pending(&self) -> bool {
        matches!(self, PipedCode::Pending)
    }
}

type Key = (CodeHash, SocketAddr);

/// One slot as the waiters see it.
struct Offer {
    id: u64,
    rx: watch::Receiver<PipedCode>,
    /// Set by the waiter that takes this slot's code; a slot serves once.
    served: Arc<AtomicBool>,
}

/// See the module doc.
pub(crate) struct PipedCodeSlots {
    slots: DashMap<Key, Vec<Offer>>,
    next_id: AtomicU64,
}

impl Default for PipedCodeSlots {
    fn default() -> Self {
        Self {
            slots: crate::util::compact_dashmap(),
            next_id: AtomicU64::new(0),
        }
    }
}

/// The relay driver's end of a slot. Dropping it marks the slot
/// `Unavailable` if nothing was published and removes it.
pub(crate) struct PipedCodeSlot {
    slots: Arc<PipedCodeSlots>,
    key: Key,
    id: u64,
    tx: watch::Sender<PipedCode>,
}

impl PipedCodeSlots {
    /// Open a slot for a body piped to `upstream` whose header named
    /// `code_hash`.
    pub(crate) fn open(
        self: &Arc<Self>,
        code_hash: CodeHash,
        upstream: SocketAddr,
    ) -> PipedCodeSlot {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = watch::channel(PipedCode::Pending);
        let key = (code_hash, upstream);
        let mut entry = self.slots.entry(key).or_default();
        if entry.len() >= MAX_SLOTS_PER_KEY {
            entry.remove(0);
        }
        entry.push(Offer {
            id,
            rx,
            served: Arc::new(AtomicBool::new(false)),
        });
        drop(entry);
        PipedCodeSlot {
            slots: self.clone(),
            key,
            id,
            tx,
        }
    }

    /// Wait up to `wait` for any slot for (`code_hash`, `requester`) to hold
    /// code, and take it: a slot's code is returned to one caller only.
    /// Inline code is taken before a stream. `None` when there is no slot,
    /// when every slot ends without code or has been taken, or at the end of
    /// the wait.
    pub(crate) async fn wait_for_code(
        &self,
        code_hash: CodeHash,
        requester: SocketAddr,
        wait: std::time::Duration,
    ) -> Option<PipedCode> {
        let mut offers: Vec<(watch::Receiver<PipedCode>, Arc<AtomicBool>)> = self
            .slots
            .get(&(code_hash, requester))?
            .iter()
            .map(|offer| (offer.rx.clone(), offer.served.clone()))
            .collect();
        let found = async move {
            loop {
                // Drop slots another caller took; they will not serve again.
                offers.retain(|(_, served)| !served.load(Ordering::Acquire));
                let mut pending = false;
                let mut stream = None;
                let mut inline = None;
                for (index, (rx, _)) in offers.iter().enumerate() {
                    match &*rx.borrow() {
                        PipedCode::Inline(_) => {
                            inline = Some(index);
                            break;
                        }
                        PipedCode::Stream { .. } => {
                            stream = stream.or(Some(index));
                        }
                        PipedCode::Pending => pending = true,
                        PipedCode::Unavailable => {}
                    }
                }
                if let Some(index) = inline.or(stream) {
                    let (rx, served) = &offers[index];
                    if served
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        return Some(rx.borrow().clone());
                    }
                    // Taken by another caller between the check and here.
                    continue;
                }
                if !pending || offers.is_empty() {
                    return None;
                }
                let changes = offers.iter_mut().map(|(rx, _)| Box::pin(rx.changed()));
                let (changed, index, rest) = futures::future::select_all(changes).await;
                drop(rest);
                if changed.is_err() {
                    // The driver's end is gone (it marks `Unavailable` first,
                    // so this is a backstop).
                    offers.swap_remove(index);
                    if offers.is_empty() {
                        return None;
                    }
                }
            }
        };
        tokio::time::timeout(wait, found).await.ok().flatten()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.slots.iter().map(|e| e.value().len()).sum()
    }
}

impl PipedCodeSlot {
    /// Publish the reply to the relay's own code fetch.
    pub(crate) fn publish(&self, code: PipedCode) {
        self.tx.send_replace(code);
    }

    /// Publish `code` unless something was published already.
    pub(crate) fn publish_if_pending(&self, code: PipedCode) {
        self.tx.send_if_modified(|value| {
            if value.is_pending() {
                *value = code;
                true
            } else {
                false
            }
        });
    }
}

impl Drop for PipedCodeSlot {
    fn drop(&mut self) {
        // A waiter must not keep waiting for a fetch that will not happen.
        self.tx.send_if_modified(|value| {
            if value.is_pending() {
                *value = PipedCode::Unavailable;
                true
            } else {
                false
            }
        });
        if let Some(mut entry) = self.slots.slots.get_mut(&self.key) {
            entry.retain(|offer| offer.id != self.id);
        }
        self.slots
            .slots
            .remove_if(&self.key, |_, slots| slots.is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn hash(n: u8) -> CodeHash {
        CodeHash::new([n; 32])
    }

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn code() -> Arc<ContractCode<'static>> {
        Arc::new(ContractCode::from(vec![1u8, 2, 3]))
    }

    #[tokio::test]
    async fn a_waiter_gets_code_published_after_it_started_waiting() {
        let slots = Arc::new(PipedCodeSlots::default());
        let slot = slots.open(hash(1), addr(1));
        let waiter = {
            let slots = slots.clone();
            tokio::spawn(async move {
                slots
                    .wait_for_code(hash(1), addr(1), Duration::from_secs(5))
                    .await
            })
        };
        tokio::task::yield_now().await;
        slot.publish(PipedCode::Inline(code()));
        assert!(matches!(
            waiter.await.unwrap(),
            Some(PipedCode::Inline(c)) if c.data() == [1, 2, 3]
        ));
    }

    #[tokio::test]
    async fn a_slot_answers_only_its_own_code_hash_and_upstream() {
        let slots = Arc::new(PipedCodeSlots::default());
        let slot = slots.open(hash(1), addr(1));
        slot.publish(PipedCode::Inline(code()));
        let short = Duration::from_millis(10);
        assert!(slots.wait_for_code(hash(2), addr(1), short).await.is_none());
        assert!(slots.wait_for_code(hash(1), addr(2), short).await.is_none());
        assert!(slots.wait_for_code(hash(1), addr(1), short).await.is_some());
    }

    #[tokio::test]
    async fn a_driver_that_ends_without_code_ends_the_wait_at_once() {
        let slots = Arc::new(PipedCodeSlots::default());
        let slot = slots.open(hash(1), addr(1));
        let waiter = {
            let slots = slots.clone();
            tokio::spawn(async move {
                slots
                    .wait_for_code(hash(1), addr(1), Duration::from_secs(3600))
                    .await
            })
        };
        tokio::task::yield_now().await;
        drop(slot);
        let got = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("the wait ends when the only slot ends")
            .unwrap();
        assert!(got.is_none());
        assert_eq!(slots.len(), 0, "the slot is removed with its driver");
    }

    #[tokio::test]
    async fn an_unavailable_slot_does_not_hide_another_with_code() {
        let slots = Arc::new(PipedCodeSlots::default());
        let failed = slots.open(hash(1), addr(1));
        let good = slots.open(hash(1), addr(1));
        failed.publish(PipedCode::Unavailable);
        let waiter = {
            let slots = slots.clone();
            tokio::spawn(async move {
                slots
                    .wait_for_code(hash(1), addr(1), Duration::from_secs(5))
                    .await
            })
        };
        tokio::task::yield_now().await;
        good.publish(PipedCode::Inline(code()));
        assert!(matches!(waiter.await.unwrap(), Some(PipedCode::Inline(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn a_pending_slot_bounds_the_wait() {
        let slots = Arc::new(PipedCodeSlots::default());
        let _slot = slots.open(hash(1), addr(1));
        let started = tokio::time::Instant::now();
        let got = slots
            .wait_for_code(hash(1), addr(1), Duration::from_secs(8))
            .await;
        assert!(got.is_none());
        assert_eq!(started.elapsed(), Duration::from_secs(8));
    }

    fn stream() -> PipedCode {
        PipedCode::Stream {
            stream: crate::transport::IncomingStream::from(
                crate::transport::peer_connection::streaming::StreamHandle::new_quic(
                    crate::transport::StreamId::next(),
                    3,
                ),
            ),
            total_size: 3,
        }
    }

    /// One piped body is followed by one `FetchCode`: a requester repeating
    /// it under fresh transaction ids gets the slot's code once, not a fresh
    /// pipe of the code stream per request.
    #[tokio::test]
    async fn a_slot_serves_its_code_once() {
        let short = Duration::from_millis(10);
        for published in [stream(), PipedCode::Inline(code())] {
            let slots = Arc::new(PipedCodeSlots::default());
            let slot = slots.open(hash(1), addr(1));
            slot.publish(published);
            assert!(slots.wait_for_code(hash(1), addr(1), short).await.is_some());
            assert!(
                slots.wait_for_code(hash(1), addr(1), short).await.is_none(),
                "a second request for the same slot gets nothing"
            );
            // A second piped GET's slot serves its own request.
            let other = slots.open(hash(1), addr(1));
            other.publish(PipedCode::Inline(code()));
            assert!(slots.wait_for_code(hash(1), addr(1), short).await.is_some());
        }
    }

    /// Two waiters on one slot: exactly one gets the code.
    #[tokio::test]
    async fn concurrent_waiters_on_one_slot_get_its_code_once() {
        let slots = Arc::new(PipedCodeSlots::default());
        let slot = slots.open(hash(1), addr(1));
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let slots = slots.clone();
                tokio::spawn(async move {
                    slots
                        .wait_for_code(hash(1), addr(1), Duration::from_secs(5))
                        .await
                })
            })
            .collect();
        tokio::task::yield_now().await;
        slot.publish(PipedCode::Inline(code()));
        let mut got = 0;
        for waiter in waiters {
            if waiter.await.unwrap().is_some() {
                got += 1;
            }
        }
        assert_eq!(got, 1);
    }

    /// Inline code, already hash-checked, is served before a stream nobody
    /// has checked yet.
    #[tokio::test]
    async fn inline_code_is_preferred_over_a_stream() {
        let slots = Arc::new(PipedCodeSlots::default());
        let streamed = slots.open(hash(1), addr(1));
        let inline = slots.open(hash(1), addr(1));
        streamed.publish(stream());
        inline.publish(PipedCode::Inline(code()));
        let short = Duration::from_millis(10);
        assert!(matches!(
            slots.wait_for_code(hash(1), addr(1), short).await,
            Some(PipedCode::Inline(_))
        ));
        assert!(matches!(
            slots.wait_for_code(hash(1), addr(1), short).await,
            Some(PipedCode::Stream { .. })
        ));
    }

    #[test]
    fn at_most_max_slots_per_key_are_offered_and_the_oldest_goes_first() {
        let slots = Arc::new(PipedCodeSlots::default());
        let held: Vec<_> = (0..MAX_SLOTS_PER_KEY + 3)
            .map(|_| slots.open(hash(1), addr(1)))
            .collect();
        assert_eq!(slots.len(), MAX_SLOTS_PER_KEY);
        let offered: Vec<u64> = slots
            .slots
            .get(&(hash(1), addr(1)))
            .unwrap()
            .iter()
            .map(|offer| offer.id)
            .collect();
        assert_eq!(offered.first(), Some(&held[3].id));
        drop(held);
        assert_eq!(slots.len(), 0);
    }
}
