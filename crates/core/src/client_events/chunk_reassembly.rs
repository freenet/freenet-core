//! Reassembly of chunked client requests, bounded by bytes.
//!
//! A client sends a request over 512 KiB as a series of
//! `ClientRequest::StreamChunk` messages. The stdlib [`ReassemblyBuffer`] puts
//! them back together and limits the number of streams and chunks.
//! [`BoundedReassembly`] wraps it and adds:
//!
//! * a byte limit per connection, per hosted user (over all their connections)
//!   and per node, all charged before a chunk is stored;
//! * expiry that does not depend on the client sending anything: the connection
//!   loop calls [`BoundedReassembly::expire`] on every ping tick.
//!
//! Chunks are transport framing and do not count as operations for the per-user
//! rate limit (`user_op_rate_limit`), so these limits are what bounds them.
//!
//! # When a limit is reached
//!
//! The chunk is refused and the stream it belongs to is dropped, since it can no
//! longer complete. The client gets one error; the rest of that stream's chunks
//! are ignored. The same happens to a stream that takes longer than
//! [`STREAM_TTL`]. Requests small enough to need no chunking are unaffected.
//!
//! Nothing a client sends renews a stream, so held bytes always come free, but a
//! client may start another upload as soon as they do. One user is therefore
//! limited to half of the node's budget (or one largest upload, where half is
//! less than that), which leaves the rest to others.
//!
//! Expiry runs when a chunk arrives and on every ping tick. While the connection
//! loop is busy sending a response it runs late; the bytes stay charged until
//! then, so the limits hold regardless.
//!
//! # What is not counted
//!
//! Only bytes waiting for the rest of their stream. A single WebSocket message
//! being received or decoded, and the copy made when a stream completes, are
//! bounded by [`WEBSOCKET_MAX_MESSAGE_SIZE`] per connection as for any request.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use freenet_stdlib::client_api::streaming::{
    CHUNK_SIZE, MAX_CONCURRENT_STREAMS, MAX_TOTAL_CHUNKS, ReassemblyBuffer, StreamError,
};
use parking_lot::Mutex;
// Connection state of the client API, which the simulation does not drive; its
// tests pause and advance tokio's clock.
use tokio::time::Instant;

use super::WEBSOCKET_MAX_MESSAGE_SIZE;
use crate::wasm_runtime::UserId;

/// Bytes of unfinished chunked requests one connection may hold: as much as the
/// largest request accepted in a single message, so chunking cannot carry a
/// larger request than that either. The stdlib clients refuse to send more than
/// 64 MiB in chunks and send one request's chunks before the next one's.
const PER_CONNECTION_BYTES: usize = WEBSOCKET_MAX_MESSAGE_SIZE;

/// The largest request the stdlib clients send in chunks: 64 MiB.
const LARGEST_UPLOAD_BYTES: usize = MAX_TOTAL_CHUNKS as usize * CHUNK_SIZE;

/// Most bytes of unfinished chunked requests one hosted user may hold over all
/// their connections, however large the node's budget: room for the largest
/// upload from several tabs at once.
const PER_USER_MAX_BYTES: usize = 2 * PER_CONNECTION_BYTES;

/// Share of the node's memory limit that unfinished chunked requests of all
/// connections together may use, as a divisor: one eighth, the share hosted
/// contracts get by default (`DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE`).
const NODE_MEMORY_DIVISOR: usize = 8;

/// Most the node-wide budget grows to on a large host: 2 GiB, or 32 of the
/// largest uploads in progress at once.
const CHUNK_REASSEMBLY_MAX_BYTES: usize = 32 * LARGEST_UPLOAD_BYTES;

/// How long a stream may take to complete, counted from its first chunk. Equal
/// to the stdlib buffer's own (private) limit, which it applies only when a
/// chunk arrives. If the stdlib drops a stream a moment before this module
/// does, its bytes stay charged until the next [`BoundedReassembly::expire`].
/// A largest upload therefore needs about 9 Mbit/s, as it did before.
pub(super) const STREAM_TTL: Duration = Duration::from_secs(60);

/// Bytes held per node and per hosted user. One per node, shared by all its
/// client connections; not process-global, so nodes sharing a process do not
/// share limits.
#[derive(Clone)]
pub(super) struct ReassemblyBudget(Arc<Inner>);

struct Inner {
    node_limit: usize,
    user_limit: usize,
    held: Mutex<Held>,
}

/// One lock for both totals, not a `DashMap` of users, because a charge has to
/// check and change the two together. It is held for a few additions.
#[derive(Default)]
struct Held {
    node: usize,
    /// Only users holding at least one byte have an entry, so `node_limit`
    /// bounds the map too.
    users: HashMap<UserId, usize>,
}

impl ReassemblyBudget {
    /// The budget for a node on this host.
    pub(super) fn for_host() -> Self {
        let node_limit =
            chunk_reassembly_budget_for(crate::wasm_runtime::read_total_ram_bytes().unwrap_or(0));
        Self::new(node_limit, user_limit_within(node_limit))
    }

    fn new(node_limit: usize, user_limit: usize) -> Self {
        Self(Arc::new(Inner {
            node_limit,
            user_limit,
            held: Mutex::new(Held::default()),
        }))
    }

    /// Charge `bytes`, or change nothing and say which limit is in the way.
    fn charge(&self, user: Option<&UserId>, bytes: usize) -> Result<(), ReassemblyError> {
        if bytes == 0 {
            return Ok(());
        }
        let mut held = self.0.held.lock();
        let node = held.node.saturating_add(bytes);
        if node > self.0.node_limit {
            return Err(ReassemblyError::NodeLimit);
        }
        if let Some(user) = user {
            let total = held.users.get(user).copied().unwrap_or(0) + bytes;
            if total > self.0.user_limit {
                return Err(ReassemblyError::UserLimit {
                    max: self.0.user_limit,
                });
            }
            held.users.insert(*user, total);
        }
        held.node = node;
        Ok(())
    }

    fn release(&self, user: Option<&UserId>, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut held = self.0.held.lock();
        held.node = held.node.saturating_sub(bytes);
        if let Some(user) = user
            && let Some(total) = held.users.get_mut(user)
        {
            *total = total.saturating_sub(bytes);
            if *total == 0 {
                held.users.remove(user);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn held_bytes(&self) -> usize {
        self.0.held.lock().node
    }

    #[cfg(test)]
    pub(super) fn held_by(&self, user: &UserId) -> usize {
        self.0.held.lock().users.get(user).copied().unwrap_or(0)
    }
}

/// The node-wide budget for a node that may use `memory_limit` bytes. Never less
/// than one connection's limit, so the largest request still fits on a small
/// host (or one whose memory cannot be read, given as 0).
pub(crate) fn chunk_reassembly_budget_for(memory_limit: usize) -> usize {
    (memory_limit / NODE_MEMORY_DIVISOR).clamp(PER_CONNECTION_BYTES, CHUNK_REASSEMBLY_MAX_BYTES)
}

/// One hosted user's limit on a node whose budget is `node_limit`.
fn user_limit_within(node_limit: usize) -> usize {
    (node_limit / 2).clamp(LARGEST_UPLOAD_BYTES, PER_USER_MAX_BYTES)
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ReassemblyError {
    #[error(transparent)]
    Stream(#[from] StreamError),
    #[error("unfinished chunked requests on this connection exceed {max} bytes")]
    ConnectionLimit { max: usize },
    #[error("unfinished chunked requests of this user exceed {max} bytes; retry shortly")]
    UserLimit { max: usize },
    #[error("the node is receiving too many large requests; retry shortly")]
    NodeLimit,
    #[error("chunked request took longer than {} seconds to arrive", STREAM_TTL.as_secs())]
    Expired,
}

/// A stream whose chunks so far are in the stdlib buffer.
struct Receiving {
    bytes: usize,
    opened: Instant,
}

/// A stream that was dropped before it completed. It holds no bytes.
struct Dropped {
    stream_id: u32,
    /// The client has been sent the error.
    reported: bool,
}

/// One connection's chunked requests. Dropping it, however the connection
/// ends, returns its bytes to the budget.
pub(super) struct BoundedReassembly {
    buffer: ReassemblyBuffer,
    streams: HashMap<u32, Receiving>,
    /// The last few dropped streams, oldest first, whose remaining chunks are
    /// ignored. As many as can be in progress at once; forgetting one early
    /// only means its next chunk is judged again.
    dropped: VecDeque<Dropped>,
    /// Sum of `bytes` over the receiving streams.
    held: usize,
    budget: ReassemblyBudget,
    /// The connection's hosted user, if it has one.
    user: Option<UserId>,
}

impl BoundedReassembly {
    pub(super) fn new(budget: ReassemblyBudget, user: Option<UserId>) -> Self {
        Self {
            buffer: ReassemblyBuffer::new(),
            streams: HashMap::new(),
            dropped: VecDeque::new(),
            held: 0,
            budget,
            user,
        }
    }

    /// Take one chunk. Returns the whole payload when it completes a stream.
    pub(super) fn receive_chunk(
        &mut self,
        stream_id: u32,
        index: u32,
        total: u32,
        data: Bytes,
    ) -> Result<Option<Vec<u8>>, ReassemblyError> {
        self.expire();
        if let Some(at) = self.dropped.iter().position(|d| d.stream_id == stream_id) {
            if index != 0 {
                let reported = std::mem::replace(&mut self.dropped[at].reported, true);
                return if reported {
                    Ok(None)
                } else {
                    Err(ReassemblyError::Expired)
                };
            }
            // Clients send chunks in order, so this is a new request reusing
            // the id.
            self.dropped.remove(at);
        }

        let len = data.len();
        if let Err(refused) = self.charge(len) {
            self.drop_stream(stream_id, true);
            return Err(refused);
        }
        // Read before the stdlib reads its own clock, so that this module
        // expires the stream first.
        let now = Instant::now();
        match self.buffer.receive_chunk(stream_id, index, total, data) {
            Ok(None) => {
                self.streams
                    .entry(stream_id)
                    .or_insert(Receiving {
                        bytes: 0,
                        opened: now,
                    })
                    .bytes += len;
                Ok(None)
            }
            Ok(Some(payload)) => {
                self.release(len);
                self.forget(stream_id);
                Ok(Some(payload))
            }
            // The stdlib stored nothing and kept the stream as it was.
            Err(error) => {
                self.release(len);
                Err(error.into())
            }
        }
    }

    /// Drop streams that have been incomplete for [`STREAM_TTL`]. The client is
    /// told if it sends another chunk of one.
    pub(super) fn expire(&mut self) {
        let expired: Vec<u32> = self
            .streams
            .iter()
            .filter(|(_, stream)| stream.opened.elapsed() >= STREAM_TTL)
            .map(|(id, _)| *id)
            .collect();
        for id in expired {
            self.drop_stream(id, false);
        }
    }

    /// Drop an incomplete stream and ignore the rest of its chunks.
    fn drop_stream(&mut self, stream_id: u32, reported: bool) {
        self.forget(stream_id);
        if self.dropped.len() >= MAX_CONCURRENT_STREAMS {
            self.dropped.pop_front();
        }
        self.dropped.push_back(Dropped {
            stream_id,
            reported,
        });
    }

    /// Remove a stream and return its bytes.
    fn forget(&mut self, stream_id: u32) {
        self.buffer.remove_stream(stream_id);
        if let Some(Receiving { bytes, .. }) = self.streams.remove(&stream_id) {
            self.release(bytes);
        }
    }

    fn charge(&mut self, bytes: usize) -> Result<(), ReassemblyError> {
        let held = self.held.saturating_add(bytes);
        if held > PER_CONNECTION_BYTES {
            return Err(ReassemblyError::ConnectionLimit {
                max: PER_CONNECTION_BYTES,
            });
        }
        self.budget.charge(self.user.as_ref(), bytes)?;
        self.held = held;
        Ok(())
    }

    fn release(&mut self, bytes: usize) {
        self.held = self.held.saturating_sub(bytes);
        self.budget.release(self.user.as_ref(), bytes);
    }
}

impl Drop for BoundedReassembly {
    fn drop(&mut self) {
        self.budget.release(self.user.as_ref(), self.held);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1024 * 1024;

    fn chunk(len: usize) -> Bytes {
        Bytes::from(vec![7u8; len])
    }

    fn user(token: &[u8]) -> Option<UserId> {
        Some(*crate::wasm_runtime::UserSecretContext::from_token(token).user_id())
    }

    fn users_tracked(budget: &ReassemblyBudget) -> usize {
        budget.0.held.lock().users.len()
    }

    /// The largest request a stdlib client sends in chunks still arrives.
    #[test]
    fn the_largest_client_upload_fits_every_limit() {
        let node_limit = chunk_reassembly_budget_for(0);
        let budget = ReassemblyBudget::new(node_limit, user_limit_within(node_limit));
        let mut conn = BoundedReassembly::new(budget.clone(), user(b"a"));
        let piece = chunk(CHUNK_SIZE);
        for index in 0..MAX_TOTAL_CHUNKS - 1 {
            let out = conn.receive_chunk(1, index, MAX_TOTAL_CHUNKS, piece.clone());
            assert!(out.unwrap().is_none());
        }
        let whole = conn
            .receive_chunk(1, MAX_TOTAL_CHUNKS - 1, MAX_TOTAL_CHUNKS, piece)
            .unwrap()
            .expect("complete");
        assert_eq!(whole.len(), MAX_TOTAL_CHUNKS as usize * CHUNK_SIZE);
        assert_eq!(budget.held_bytes(), 0, "a completed stream holds nothing");
        assert_eq!(users_tracked(&budget), 0);
    }

    #[test]
    fn a_connection_may_hold_its_limit_and_not_a_byte_more() {
        let budget = ReassemblyBudget::new(usize::MAX, usize::MAX);
        let mut conn = BoundedReassembly::new(budget.clone(), None);
        conn.receive_chunk(1, 0, 3, chunk(PER_CONNECTION_BYTES))
            .unwrap();
        assert_eq!(budget.held_bytes(), PER_CONNECTION_BYTES);
        assert!(matches!(
            conn.receive_chunk(1, 1, 3, chunk(1)),
            Err(ReassemblyError::ConnectionLimit { .. })
        ));
        assert_eq!(budget.held_bytes(), 0, "the refused stream is dropped");
    }

    /// A user cannot get more by opening more connections, and does not use up
    /// anyone else's allowance.
    #[test]
    fn a_users_connections_share_one_limit() {
        let budget = ReassemblyBudget::new(usize::MAX, 10);
        let mut first = BoundedReassembly::new(budget.clone(), user(b"a"));
        let mut second = BoundedReassembly::new(budget.clone(), user(b"a"));
        let mut other = BoundedReassembly::new(budget.clone(), user(b"b"));
        first.receive_chunk(1, 0, 2, chunk(6)).unwrap();
        assert!(matches!(
            second.receive_chunk(1, 0, 2, chunk(5)),
            Err(ReassemblyError::UserLimit { max: 10 })
        ));
        other.receive_chunk(1, 0, 2, chunk(10)).unwrap();
        drop(first);
        second.receive_chunk(2, 0, 2, chunk(10)).unwrap();
        assert_eq!(budget.held_bytes(), 20);
    }

    #[test]
    fn all_connections_share_the_node_limit() {
        let budget = ReassemblyBudget::new(10, 10);
        let mut hosted = BoundedReassembly::new(budget.clone(), user(b"a"));
        let mut local = BoundedReassembly::new(budget.clone(), None);
        hosted.receive_chunk(1, 0, 2, chunk(6)).unwrap();
        assert!(matches!(
            local.receive_chunk(1, 0, 2, chunk(5)),
            Err(ReassemblyError::NodeLimit)
        ));
        local.receive_chunk(2, 0, 2, chunk(4)).unwrap();
        assert_eq!(budget.held_bytes(), 10);
    }

    #[test]
    fn closing_a_connection_returns_its_bytes() {
        let budget = ReassemblyBudget::new(100, 100);
        let mut conn = BoundedReassembly::new(budget.clone(), user(b"a"));
        conn.receive_chunk(1, 0, 2, chunk(30)).unwrap();
        conn.receive_chunk(2, 0, 2, chunk(30)).unwrap();
        assert_eq!(budget.held_bytes(), 60);
        drop(conn);
        assert_eq!(budget.held_bytes(), 0);
        assert_eq!(users_tracked(&budget), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unfinished_stream_expires_without_another_chunk() {
        let budget = ReassemblyBudget::new(100, 100);
        let mut conn = BoundedReassembly::new(budget.clone(), None);
        conn.receive_chunk(1, 0, 3, chunk(30)).unwrap();
        tokio::time::advance(STREAM_TTL - Duration::from_millis(1)).await;
        conn.expire();
        assert_eq!(budget.held_bytes(), 30);
        tokio::time::advance(Duration::from_millis(1)).await;
        conn.expire();
        assert_eq!(budget.held_bytes(), 0);
        // The client is told once, and nothing more is stored for the stream.
        assert!(matches!(
            conn.receive_chunk(1, 1, 3, chunk(1)),
            Err(ReassemblyError::Expired)
        ));
        assert!(conn.receive_chunk(1, 2, 3, chunk(1)).unwrap().is_none());
        assert_eq!(budget.held_bytes(), 0);
    }

    /// A chunk of one stream expires the others, so their bytes are available
    /// to it.
    #[tokio::test(start_paused = true)]
    async fn a_new_chunk_expires_old_streams_first() {
        let budget = ReassemblyBudget::new(100, 100);
        let mut conn = BoundedReassembly::new(budget.clone(), None);
        conn.receive_chunk(1, 0, 2, chunk(100)).unwrap();
        tokio::time::advance(STREAM_TTL).await;
        conn.receive_chunk(2, 0, 2, chunk(100)).unwrap();
        assert_eq!(budget.held_bytes(), 100);
    }

    /// More chunks do not extend a stream's life.
    #[tokio::test(start_paused = true)]
    async fn sending_more_chunks_does_not_renew_a_stream() {
        let budget = ReassemblyBudget::new(100, 100);
        let mut conn = BoundedReassembly::new(budget.clone(), None);
        conn.receive_chunk(1, 0, 9, chunk(1)).unwrap();
        tokio::time::advance(STREAM_TTL / 2).await;
        conn.receive_chunk(1, 1, 9, chunk(1)).unwrap();
        tokio::time::advance(STREAM_TTL / 2).await;
        conn.expire();
        assert_eq!(budget.held_bytes(), 0);
    }

    /// The client hears about a refused stream once, the rest of its chunks are
    /// not stored, and the id can be used again.
    #[test]
    fn the_rest_of_a_refused_stream_is_ignored() {
        let budget = ReassemblyBudget::new(10, 10);
        let mut conn = BoundedReassembly::new(budget.clone(), None);
        conn.receive_chunk(1, 0, 4, chunk(8)).unwrap();
        assert!(conn.receive_chunk(1, 1, 4, chunk(8)).is_err());
        assert!(conn.receive_chunk(1, 2, 4, chunk(8)).unwrap().is_none());
        assert!(conn.receive_chunk(1, 3, 4, chunk(8)).unwrap().is_none());
        assert_eq!(budget.held_bytes(), 0);

        assert!(conn.receive_chunk(1, 0, 2, chunk(2)).unwrap().is_none());
        let whole = conn.receive_chunk(1, 1, 2, chunk(2)).unwrap();
        assert_eq!(whole.map(|w| w.len()), Some(4));
    }

    /// Only the latest refused streams are remembered: their chunks are still
    /// ignored, while one of a forgotten stream is judged again.
    #[test]
    fn refused_streams_do_not_accumulate() {
        let budget = ReassemblyBudget::new(10, 10);
        let mut conn = BoundedReassembly::new(budget, None);
        for id in 0..1000 {
            assert!(conn.receive_chunk(id, 0, 2, chunk(11)).is_err());
        }
        assert!(conn.streams.is_empty());
        assert_eq!(conn.dropped.len(), MAX_CONCURRENT_STREAMS);
        assert!(conn.receive_chunk(999, 1, 2, chunk(11)).unwrap().is_none());
        assert!(conn.receive_chunk(0, 1, 2, chunk(11)).is_err());
    }

    /// A chunk the stdlib rejects costs nothing and leaves its stream usable.
    #[test]
    fn a_malformed_chunk_is_not_charged() {
        let budget = ReassemblyBudget::new(100, 100);
        let mut conn = BoundedReassembly::new(budget.clone(), user(b"a"));
        conn.receive_chunk(1, 0, 2, chunk(5)).unwrap();
        for (index, total) in [(0, 2), (1, 3), (2, 2), (0, 0), (0, MAX_TOTAL_CHUNKS + 1)] {
            assert!(matches!(
                conn.receive_chunk(1, index, total, chunk(5)),
                Err(ReassemblyError::Stream(_))
            ));
            assert_eq!(budget.held_bytes(), 5);
        }
        let whole = conn.receive_chunk(1, 1, 2, chunk(5)).unwrap();
        assert_eq!(whole.map(|w| w.len()), Some(10));
        assert_eq!(budget.held_bytes(), 0);
    }

    #[test]
    fn the_node_limit_follows_memory_between_its_bounds() {
        assert_eq!(chunk_reassembly_budget_for(0), PER_CONNECTION_BYTES);
        assert_eq!(chunk_reassembly_budget_for(512 * MIB), PER_CONNECTION_BYTES);
        assert_eq!(chunk_reassembly_budget_for(2048 * MIB), 256 * MIB);
        assert_eq!(
            chunk_reassembly_budget_for(usize::MAX / 2),
            CHUNK_REASSEMBLY_MAX_BYTES
        );
    }

    /// On every size of host a user can send the largest upload, and cannot use
    /// up the node's budget.
    #[test]
    fn one_user_never_gets_the_whole_node_budget() {
        for memory_mib in [0, 512, 1024, 1600, 2048, 4096] {
            let node = chunk_reassembly_budget_for(memory_mib * MIB);
            let user = user_limit_within(node);
            assert!(user >= LARGEST_UPLOAD_BYTES, "{memory_mib} MiB");
            assert!(user < node, "{memory_mib} MiB: {user} of {node}");
        }
        assert_eq!(
            user_limit_within(CHUNK_REASSEMBLY_MAX_BYTES),
            PER_USER_MAX_BYTES
        );
    }

    #[test]
    fn concurrent_charges_never_pass_the_limit() {
        let budget = ReassemblyBudget::new(100, 100);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..1000 {
                        if budget.charge(None, 30).is_ok() {
                            assert!(budget.held_bytes() <= 100);
                            budget.release(None, 30);
                        }
                    }
                });
            }
        });
        assert_eq!(budget.held_bytes(), 0);
    }
}
