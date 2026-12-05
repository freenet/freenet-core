//! What a connection has handed to the node, kept to refuse repeats: the
//! registry that receives its inbound streams, the hashes of the messages it
//! dispatched, and the ids of the streams it completed. Moved out of
//! `PeerConnection` unchanged, so a connection with no UDP session can keep
//! the same record.

use std::net::SocketAddr;

use super::StreamId;
use super::inbound_budget::{InboundKey, SharedInboundBudget};
use crate::transport::quic::path::{InboundShort, InboundStreamArrival};

/// What became of a stream that arrived on a QUIC path.
pub(super) enum TakenStream {
    /// Its id was in use on UDP or used before: cancelled and released.
    IdInUse,
    /// It ended while it waited, or there is no registry: cancelled and
    /// released.
    Dropped,
    /// Registered with the node; `message` is its announcing message, unless
    /// there was none or it was already dispatched.
    Registered {
        stream_id: StreamId,
        message: Option<Vec<u8>>,
    },
}

pub(super) struct InboundDispatch {
    /// Registry that receives inbound operations streams, handling the race
    /// between stream fragments and metadata messages
    /// (RequestStreaming/ResponseStreaming).
    /// Set by the node layer after connection establishment.
    pub(super) inbound_stream_registry:
        Option<std::sync::Arc<dyn crate::transport::InboundStreamRegistry>>,
    /// Generation token returned by `InboundStreamRegistry::register_connection`
    /// when `inbound_stream_registry` was attached. Passed back to
    /// `cancel_peer_waiters` on drop so a dropped connection only wakes its own
    /// waiters and never cancels waiters registered after a fast reconnect.
    pub(super) conn_gen: Option<u64>,
    /// LRU cache of recently dispatched metadata hashes (capacity 1000), used to dedup
    /// embedded-metadata-in-fragment-#1 against the separate ShortMessage.
    ///
    /// Uses `DefaultHasher` (not cryptographic). A hash collision would cause
    /// a silent metadata drop, leading to a 60-second operation timeout for
    /// the affected stream -- acceptable given the small working set and
    /// negligible collision probability. See issue #3317.
    pub(super) dispatched_msg_hashes: lru::LruCache<u64, ()>,
    /// Recently completed (and released) inbound streams, so a late
    /// retransmission does not start one again.
    pub(super) completed_inbound_streams: lru::LruCache<StreamId, ()>,
}

impl InboundDispatch {
    /// Attach `registry` for `remote_addr`, registering this connection's
    /// generation token (and releasing any previously attached registry first).
    pub(super) fn set_registry(
        &mut self,
        remote_addr: SocketAddr,
        registry: std::sync::Arc<dyn crate::transport::InboundStreamRegistry>,
    ) {
        if let Some(old_registry) = self.inbound_stream_registry.take() {
            let old_gen = self.conn_gen.take().unwrap_or(0);
            old_registry.cancel_peer_waiters(remote_addr, old_gen);
        }
        let conn_gen = registry.register_connection(remote_addr);
        self.inbound_stream_registry = Some(registry);
        self.conn_gen = Some(conn_gen);
    }

    /// Compute a fast hash of the given bytes for dedup tracking.
    pub(super) fn msg_hash(bytes: &[u8]) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        bytes.hash(&mut h);
        h.finish()
    }

    /// Returns true if this message was already dispatched (is a duplicate).
    /// Only used on the embedded-metadata-in-fragment-#1 path to suppress
    /// duplicates when the same metadata was already dispatched as a ShortMessage.
    pub(super) fn is_duplicate_dispatch(&mut self, bytes: &[u8]) -> bool {
        self.dispatched_msg_hashes
            .put(Self::msg_hash(bytes), ())
            .is_some()
    }

    /// A Short taken from a QUIC path: its charge released and its hash
    /// remembered. Moved from `PeerConnection::take_quic_short`.
    pub(super) fn take_short(
        &mut self,
        short: InboundShort,
        budget: &SharedInboundBudget,
    ) -> Vec<u8> {
        let (payload, key) = short.into_parts();
        if let Some(key) = key {
            budget.lock().release_if_gone(key);
        }
        let bytes = Vec::from(payload);
        // Only so that the same metadata embedded in a stream is suppressed; a
        // Short itself is always delivered, as on UDP.
        self.dispatched_msg_hashes.put(Self::msg_hash(&bytes), ());
        bytes
    }

    /// A stream arrival taken from a QUIC path. Moved from
    /// `PeerConnection::take_quic_stream`; the caller records the outcome and
    /// traces the delivery.
    pub(super) fn take_stream(
        &mut self,
        arrival: InboundStreamArrival,
        budget: &SharedInboundBudget,
        remote_addr: SocketAddr,
    ) -> TakenStream {
        let InboundStreamArrival {
            stream_id,
            metadata,
            handle,
        } = arrival;
        // The stream's payload length, counted here because the reader task
        // completes the stream later, with no way to count it from there.
        // UDP counts at completion; this counts at arrival, and a stream that
        // later fails is counted too.
        let total = handle.total_bytes();
        let seen_on_udp = budget.lock().contains(InboundKey::Udp(stream_id));
        // An id in use on UDP, or used before on either path: only a faulty peer
        // or a bug sends one, and the shared budget bounds what it costs.
        if seen_on_udp || self.completed_inbound_streams.contains(&stream_id) {
            handle.cancel();
            drop(handle);
            budget.lock().release_if_gone(InboundKey::Quic(stream_id));
            tracing::debug!(
                peer_addr = %remote_addr,
                stream_id = %stream_id,
                seen_on_udp,
                "Refusing a QUIC stream whose id was already used"
            );
            return TakenStream::IdInUse;
        }
        // So a later UDP fragment with this id is refused as `AlreadyCompleted`.
        self.completed_inbound_streams.put(stream_id, ());
        // It ended while it waited in the channel. Its metadata would send an
        // operation after a stream that is gone, and the sender treats it as failed.
        if handle.is_cancelled() {
            drop(handle);
            budget.lock().release_if_gone(InboundKey::Quic(stream_id));
            if let Some(registry) = &self.inbound_stream_registry {
                registry.fail_inbound_stream(remote_addr, stream_id);
            }
            return TakenStream::Dropped;
        }
        let Some(registry) = &self.inbound_stream_registry else {
            tracing::error!(
                peer_addr = %remote_addr,
                stream_id = %stream_id,
                "A QUIC stream arrived but inbound_stream_registry is None; cancelling it"
            );
            handle.cancel();
            drop(handle);
            budget.lock().release_if_gone(InboundKey::Quic(stream_id));
            return TakenStream::Dropped;
        };
        registry.register_inbound_stream(
            remote_addr,
            stream_id,
            crate::transport::IncomingStream::from(handle),
        );
        crate::transport::TRANSPORT_METRICS.record_inbound_completed(total);
        let message = metadata
            .map(|metadata| metadata.to_vec())
            .filter(|bytes| !self.is_duplicate_dispatch(bytes));
        TakenStream::Registered { stream_id, message }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::orphan_streams::{
        OrphanStreamError, OrphanStreamRegistry, STREAM_CLAIM_TIMEOUT,
    };
    use crate::transport::peer_connection::streaming::StreamHandle;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::time::Duration;

    fn make_dispatch() -> InboundDispatch {
        InboundDispatch {
            inbound_stream_registry: None,
            conn_gen: None,
            dispatched_msg_hashes: lru::LruCache::sparse(NonZeroUsize::new(64).unwrap()),
            completed_inbound_streams: lru::LruCache::sparse(NonZeroUsize::new(64).unwrap()),
        }
    }

    #[tokio::test]
    async fn take_stream_on_cancelled_handle_notifies_registry_fail_stream() {
        let registry = Arc::new(OrphanStreamRegistry::new());
        let addr: SocketAddr = "127.0.0.1:18100".parse().unwrap();
        let mut dispatch = make_dispatch();
        dispatch.set_registry(addr, registry.clone());

        let stream_id = StreamId::next();
        let reg_clone = registry.clone();
        let waiter = tokio::spawn(async move {
            reg_clone
                .claim_or_wait(addr, stream_id, STREAM_CLAIM_TIMEOUT)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while registry.waiter_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("waiter must register");

        let handle = StreamHandle::new(stream_id, 256);
        handle.cancel();
        let budget = SharedInboundBudget::new(16, 1024 * 1024);
        let outcome = dispatch.take_stream(
            InboundStreamArrival {
                stream_id,
                metadata: None,
                handle,
            },
            &budget,
            addr,
        );
        assert!(matches!(outcome, TakenStream::Dropped));

        let res = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("cancelled handle in take_stream must wake parked waiter")
            .expect("join waiter");
        assert!(matches!(res, Err(OrphanStreamError::Refused)));
    }

    #[tokio::test]
    async fn set_registry_replaces_old_registry_and_wakes_old_waiters() {
        let old_reg = Arc::new(OrphanStreamRegistry::new());
        let new_reg = Arc::new(OrphanStreamRegistry::new());
        let addr: SocketAddr = "127.0.0.1:18101".parse().unwrap();
        let mut dispatch = make_dispatch();
        dispatch.set_registry(addr, old_reg.clone());
        let first_gen = dispatch.conn_gen.expect("gen set");

        let sid = StreamId::next();
        let old_clone = old_reg.clone();
        let old_waiter = tokio::spawn(async move {
            old_clone
                .claim_or_wait(addr, sid, STREAM_CLAIM_TIMEOUT)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while old_reg.waiter_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("old waiter must register");

        dispatch.set_registry(addr, new_reg.clone());
        assert!(dispatch.conn_gen.is_some());
        assert_eq!(first_gen, 1);

        let res = tokio::time::timeout(Duration::from_secs(1), old_waiter)
            .await
            .expect("replacing registry must wake waiters on old registry")
            .expect("join old waiter");
        assert!(matches!(res, Err(OrphanStreamError::Disconnected)));
    }
}
