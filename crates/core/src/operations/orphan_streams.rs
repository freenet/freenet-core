//! Orphan stream handling for race conditions.
//!
//! Streams may arrive before their metadata message due to network reordering.
//! This module provides a registry for "claiming" orphan streams when metadata arrives.
//!
//! # Race Condition Handling
//!
//! Two orderings are possible:
//!
//! 1. **Stream arrives first**: Transport registers stream as orphan. When `RequestStreaming`
//!    or `ResponseStreaming` arrives at operations layer, it claims the orphan.
//!
//! 2. **Metadata arrives first**: Operations layer registers a waiter. When stream
//!    fragments arrive at transport, the waiter is notified.
//!
//! # Usage
//!
//! ```ignore
//! // Transport layer: first fragment for unknown stream
//! orphan_registry.register_orphan(peer_addr, stream_id, handle);
//!
//! // Operations layer: metadata message arrives
//! let handle = orphan_registry.claim_or_wait(peer_addr, stream_id, timeout).await?;
//! ```
//!
//! # Integration
//!
//! - Transport layer (`PeerConnection`) calls `register_orphan()` when streams arrive
//! - Operations handlers call `claim_or_wait()` when metadata arrives
//! - Periodic GC task cleans up expired orphans via `gc_expired()`

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::Instant;

use dashmap::DashMap;
use tokio::sync::oneshot;

use crate::transport::StreamId;
#[cfg(test)]
use crate::transport::peer_connection::streaming::StreamHandle;
use crate::transport::{IncomingStream, StreamIdentity};

/// Timeout for unclaimed orphan streams.
/// Orphan streams not claimed within this duration are garbage collected.
/// Must be >= STREAM_CLAIM_TIMEOUT to avoid races where a waiter registers
/// just as the orphan is being cleaned up.
pub const ORPHAN_STREAM_TIMEOUT: Duration = Duration::from_secs(60);

/// Default timeout when waiting for a stream to arrive after metadata.
///
/// On resource-constrained CI runners, stream fragments can be delayed
/// significantly due to CPU contention (8 nodes doing WASM compilation
/// simultaneously), transport-level rate limiting, and Docker NAT overhead.
/// 60 seconds provides enough headroom while still failing promptly on
/// genuinely broken connections.
pub const STREAM_CLAIM_TIMEOUT: Duration = Duration::from_secs(60);

/// Registry for handling race conditions between stream fragments and metadata messages.
///
/// This registry enables safe handoff between the transport layer (which receives
/// stream fragments) and the operations layer (which receives metadata messages).
/// Key combining peer address and stream ID for collision-free lookups.
///
/// Each node numbers the streams it sends from its own counter, so
/// different peers can independently generate the same StreamId. Scoping
/// by `(SocketAddr, StreamId)` prevents collisions when two peers send
/// streams with identical IDs to the same receiver.
type StreamKey = (SocketAddr, StreamId);

/// Whichever side of the handoff got to a key first.
enum Slot {
    /// The stream arrived before its metadata (RequestStreaming /
    /// ResponseStreaming): the handle and when it was registered.
    Orphan(IncomingStream, Instant),
    /// The metadata arrived first: the claimant waiting for the stream, paired
    /// with the peer's connection generation at registration time so a dropped
    /// older connection never cancels a waiter registered after reconnect.
    Waiter(
        oneshot::Sender<Result<IncomingStream, OrphanStreamError>>,
        u64,
    ),
}

/// A claim of a stream, remembered to turn away duplicates of it.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Claim {
    claimed_at: Instant,
    /// The peer's latest connection generation when it was made, as in
    /// [`Slot::Waiter`]: not always that of the connection carrying the stream.
    conn_gen: u64,
}

impl Claim {
    /// No duplicate metadata message arrives this late.
    fn is_expired(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.claimed_at) > ORPHAN_STREAM_TIMEOUT
    }
}

/// Active connection tracking for one peer address.
struct PeerConnState {
    active_conns: usize,
    latest_gen: u64,
}

pub struct OrphanStreamRegistry {
    /// One slot per key holding either the early stream or the early claimant.
    ///
    /// Both sides live in ONE map on purpose (#5731). `register_orphan`
    /// (transport task) and `claim_or_wait` (operations task) each
    /// check-then-insert under the key's entry lock, so they cannot both miss
    /// each other. With two maps (orphans and waiters) the claim could see no
    /// orphan and park a waiter while the transport saw no waiter and parked an
    /// orphan, stranding the stream until `STREAM_CLAIM_TIMEOUT`.
    slots: crate::util::DecisionDashMap<StreamKey, Slot>,

    /// Streams that have already been claimed. Used for deduplication when
    /// both the embedded metadata (in fragment #1) and the separate metadata
    /// message arrive (only the first one should be processed).
    ///
    /// A claim is forgotten when its connection drops
    /// ([`Self::cancel_peer_waiters`]) or after `ORPHAN_STREAM_TIMEOUT`. A
    /// peer that restarts on the same address can send the ids of its previous
    /// run again, and a claim kept from that run would refuse them. Trimmed to
    /// [`MAX_CLAIMED_STREAMS`] by `gc_expired`.
    claimed_streams: DashMap<StreamKey, Claim>,

    /// Keys whose claimant gave up before the stream arrived
    /// ([`Self::abandon_claim`]), with when. A stream that arrives for one
    /// while no claimant is waiting is cancelled instead of parked: the key's
    /// `claimed_streams` entry blocks new claims, so a parked orphan would
    /// only hold its buffer until GC. A new claim of the key clears its mark.
    /// Bounded by [`MAX_ABANDONED_CLAIMS`], expired by `gc_expired`, and
    /// forgotten when the peer's last connection drops.
    abandoned: DashMap<StreamKey, Instant>,

    /// Short-lived tombstones for streams refused or failed by the transport
    /// before registration ([`Self::fail_stream`]). A late companion
    /// `ShortMessage` calling `claim_or_wait` observes the tombstone and fails
    /// fast instead of parking for `STREAM_CLAIM_TIMEOUT`. Bounded by
    /// [`MAX_FAILED_STREAMS`] (tracked via `failed_streams_size` to avoid
    /// scanning all shards under a `slots` lock), expired by `gc_expired`, and
    /// forgotten when the peer's last connection drops.
    failed_streams: DashMap<StreamKey, (OrphanStreamError, Instant)>,
    failed_streams_size: AtomicUsize,

    /// Active connection generations per peer address, used by
    /// [`Self::cancel_peer_waiters`] to wake waiters of a dropped connection
    /// without cancelling waiters registered after a fast reconnect.
    peer_conns: DashMap<SocketAddr, PeerConnState>,

    /// Monotonic generator for connection generation tokens (starts at 1; 0
    /// denotes no registered connection).
    next_conn_gen: AtomicU64,
}

/// Most claims `gc_expired` leaves in place. Past this it forgets the oldest,
/// whose duplicates are the least likely still to come.
const MAX_CLAIMED_STREAMS: usize = 4096;

/// Most abandoned claims remembered at once. Past this an abandoned stream
/// is parked and aged out by `gc_expired`, as before abandonment existed.
const MAX_ABANDONED_CLAIMS: usize = 4096;

/// Most failed-stream tombstones remembered at once. Entries age out via
/// `gc_expired` and are never refreshed by ordinary use, so rejecting new
/// tombstones at the cap bounds memory while degrading gracefully to the
/// existing claim timeout.
const MAX_FAILED_STREAMS: usize = 4096;

impl OrphanStreamRegistry {
    /// Creates a new empty registry.
    pub fn new() -> Self {
        Self {
            slots: crate::util::compact_decision_dashmap(),
            claimed_streams: crate::util::compact_dashmap(),
            abandoned: crate::util::compact_dashmap(),
            failed_streams: crate::util::compact_dashmap(),
            failed_streams_size: AtomicUsize::new(0),
            peer_conns: crate::util::compact_dashmap(),
            next_conn_gen: AtomicU64::new(0),
        }
    }

    /// Record a bounded fail-fast tombstone ONLY if `key` is currently vacant.
    ///
    /// Never overwrites an existing tombstone so repeated refused fragments
    /// cannot refresh its timestamp past `ORPHAN_STREAM_TIMEOUT`. Uses
    /// `failed_streams_size` instead of `DashMap::len()` so callers holding a
    /// `slots` shard lock never lock all `failed_streams` shards.
    fn record_failed_tombstone(&self, key: StreamKey, reason: OrphanStreamError) {
        use dashmap::mapref::entry::Entry;
        match self.failed_streams.entry(key) {
            Entry::Occupied(_) => {}
            Entry::Vacant(vacant) => {
                if self.failed_streams_size.load(Ordering::Relaxed) >= MAX_FAILED_STREAMS {
                    return;
                }
                self.failed_streams_size.fetch_add(1, Ordering::Relaxed);
                vacant.insert((reason, Instant::now()));
            }
        }
    }

    /// Remove and return a fail-fast tombstone for `key`, updating
    /// `failed_streams_size` if an entry was removed.
    fn take_failed_tombstone(&self, key: &StreamKey) -> Option<(OrphanStreamError, Instant)> {
        let removed = self.failed_streams.remove(key).map(|(_, v)| v);
        if removed.is_some() {
            self.failed_streams_size.fetch_sub(1, Ordering::Relaxed);
        }
        removed
    }

    /// Forget the fail-fast tombstones for which `keep` is false, updating
    /// `failed_streams_size`.
    fn retain_failed_tombstones(&self, keep: impl Fn(&StreamKey, Instant) -> bool) {
        let mut removed = 0usize;
        self.failed_streams.retain(|key, (_, at)| {
            let keep = keep(key, *at);
            if !keep {
                removed += 1;
            }
            keep
        });
        if removed > 0 {
            self.failed_streams_size
                .fetch_sub(removed, Ordering::Relaxed);
        }
    }

    /// Record a live connection attached to this registry for `peer_addr` and
    /// return its monotonic generation token.
    pub fn register_connection(&self, peer_addr: SocketAddr) -> u64 {
        let conn_gen = self.next_conn_gen.fetch_add(1, Ordering::Relaxed) + 1;
        let mut entry = self.peer_conns.entry(peer_addr).or_insert(PeerConnState {
            active_conns: 0,
            latest_gen: conn_gen,
        });
        entry.active_conns = entry.active_conns.saturating_add(1);
        entry.latest_gen = entry.latest_gen.max(conn_gen);
        conn_gen
    }

    /// Notify the registry that inbound stream `(peer_addr, stream_id)` failed
    /// or was refused by the transport before registration.
    ///
    /// If a live waiter is already parked at this key, it is woken immediately
    /// with `reason`. Otherwise, a bounded short-lived tombstone is recorded so
    /// a late companion `ShortMessage` calling `claim_or_wait` fails fast
    /// instead of waiting out `STREAM_CLAIM_TIMEOUT`. An already-registered
    /// `Slot::Orphan` is left intact (e.g. a duplicate stream id refused while
    /// the original stream is already queued).
    pub fn fail_stream(
        &self,
        peer_addr: SocketAddr,
        stream_id: StreamId,
        reason: OrphanStreamError,
    ) {
        use dashmap::mapref::entry::Entry;
        let key = (peer_addr, stream_id);
        match self.slots.entry(key) {
            Entry::Occupied(occupied) if matches!(occupied.get(), Slot::Waiter(..)) => {
                let is_closed = matches!(occupied.get(), Slot::Waiter(tx, _) if tx.is_closed());
                if is_closed {
                    self.record_failed_tombstone(key, reason);
                    occupied.remove();
                } else {
                    let Slot::Waiter(tx, _) = occupied.remove() else {
                        unreachable!("the match guard checked for a waiter");
                    };
                    drop(tx.send(Err(reason)));
                }
            }
            Entry::Occupied(_) => {
                // An orphan stream is already registered for this key; do not
                // disturb it.
            }
            Entry::Vacant(vacant) => {
                self.record_failed_tombstone(key, reason);
                drop(vacant);
            }
        }
    }

    /// Wake parked waiters belonging to the dropped connection (`conn_gen`)
    /// for `peer_addr` with [`OrphanStreamError::Disconnected`], while sparing
    /// waiters belonging to any surviving connection on the same address.
    ///
    /// - When the last active connection for `peer_addr` drops
    ///   (`remaining_active == 0`), wakes every waiter with
    ///   `waiter_gen <= last_gen` (covering waiters tagged while a newer
    ///   coexisting connection such as `hold_native` was briefly attached)
    ///   while sparing any newer connection registered after removal.
    /// - While another connection on `peer_addr` stays live
    ///   (`remaining_active > 0`), only wakes waiters tagged with an older
    ///   superseded generation (`waiter_gen == conn_gen && conn_gen < last_gen`).
    ///   If the newest coexisting connection drops while an older connection
    ///   survives (`conn_gen == last_gen`), live waiters are spared because
    ///   waiters registered on the surviving older connection were also tagged
    ///   with `last_gen`.
    ///
    /// Claims are tagged as waiters are, and those the same rule selects are
    /// forgotten: a peer that restarted sends its next streams on a new
    /// connection, perhaps under ids it used before. Abandoned marks and
    /// fail-fast tombstones carry no generation, so they go only with the last
    /// connection.
    pub fn cancel_peer_waiters(&self, peer_addr: SocketAddr, conn_gen: u64) {
        let (remaining_active, last_gen) = {
            use dashmap::mapref::entry::Entry;
            match self.peer_conns.entry(peer_addr) {
                Entry::Occupied(mut occupied) => {
                    let state = occupied.get_mut();
                    let last = state.latest_gen;
                    state.active_conns = state.active_conns.saturating_sub(1);
                    let rem = state.active_conns;
                    if rem == 0 {
                        occupied.remove();
                    }
                    (rem, last)
                }
                Entry::Vacant(_) => (0, conn_gen),
            }
        };

        let should_wake = |waiter_gen: u64| -> bool {
            if remaining_active == 0 {
                waiter_gen <= last_gen
            } else {
                conn_gen != 0 && waiter_gen == conn_gen && conn_gen < last_gen
            }
        };

        // Before waking the waiters, so that a retry finds the key free.
        self.claimed_streams
            .retain(|(addr, _), claim| *addr != peer_addr || !should_wake(claim.conn_gen));
        if remaining_active == 0 {
            // Both are about streams of a connection that is gone.
            self.abandoned.retain(|(addr, _), _| *addr != peer_addr);
            self.retain_failed_tombstones(|(addr, _), _| *addr != peer_addr);
        }

        // Snapshot matching keys first so we never send while holding a shard
        // guard during iteration. Re-verify the predicate atomically inside
        // `remove_if` so a concurrent `register_orphan` or newer waiter at the
        // same key is never disturbed.
        let matching_keys: Vec<StreamKey> = self
            .slots
            .iter()
            .filter_map(|entry| {
                let key = *entry.key();
                if key.0 != peer_addr {
                    return None;
                }
                match entry.value() {
                    Slot::Waiter(_, waiter_gen) if should_wake(*waiter_gen) => Some(key),
                    Slot::Orphan(..) | Slot::Waiter(..) => None,
                }
            })
            .collect();

        for key in matching_keys {
            if let Some((_, Slot::Waiter(tx, _))) = self.slots.remove_if(
                &key,
                |_, slot| matches!(slot, Slot::Waiter(_, waiter_gen) if should_wake(*waiter_gen)),
            ) {
                drop(tx.send(Err(OrphanStreamError::Disconnected)));
            }
        }
    }

    /// Give up a claim whose `claim_or_wait` future was dropped mid-wait (a
    /// streaming PUT relay driver evicted by its admission bound).
    ///
    /// Removes the dead waiter the dropped future left, cancels the stream if
    /// it already arrived in the meantime, and otherwise marks the key so the
    /// stream is cancelled when it arrives. A live waiter at the key belongs to
    /// another claimant and is left alone, unmarked.
    ///
    /// A mark only ever applies while nobody else wants the stream: marks are
    /// made, read and used up under the key's `slots` entry lock (lock order:
    /// `slots`, then `abandoned`; `gc_expired` and `cancel_peer_waiters` only
    /// delete marks, without it), a new claim of the key
    /// clears the mark, and `register_orphan` honours a mark only when no
    /// live waiter is parked. The new claim matters because `claimed_streams`
    /// forgets old claims, after which the same key can be announced and
    /// claimed again.
    pub fn abandon_claim(&self, peer_addr: SocketAddr, stream_id: StreamId) {
        use dashmap::mapref::entry::Entry;
        let key = (peer_addr, stream_id);
        match self.slots.entry(key) {
            Entry::Occupied(occupied) if matches!(occupied.get(), Slot::Orphan(..)) => {
                let Slot::Orphan(handle, _) = occupied.remove() else {
                    unreachable!("the match guard checked for an orphan");
                };
                handle.cancel();
            }
            Entry::Occupied(occupied) => {
                let Slot::Waiter(tx, _) = occupied.get() else {
                    unreachable!("the arm above took every orphan");
                };
                if tx.is_closed() {
                    // Our own dead waiter: remove it and mark, both under the
                    // entry lock.
                    if self.abandoned.len() < MAX_ABANDONED_CLAIMS {
                        self.abandoned.insert(key, Instant::now());
                    }
                    occupied.remove();
                }
                // Otherwise another claimant's live waiter: it wants the stream.
            }
            Entry::Vacant(vacant) => {
                if self.abandoned.len() < MAX_ABANDONED_CLAIMS {
                    self.abandoned.insert(key, Instant::now());
                }
                drop(vacant);
            }
        }
    }

    /// Register an orphan stream (stream arrived before metadata).
    ///
    /// If someone is already waiting for this stream, the handle is delivered
    /// immediately. Otherwise, it's stored as an orphan until claimed or timeout.
    ///
    /// `peer_addr` is the remote address of the peer that sent this stream,
    /// used to scope lookups and prevent StreamId collisions across peers.
    pub fn register_orphan(
        &self,
        peer_addr: SocketAddr,
        stream_id: StreamId,
        handle: IncomingStream,
    ) {
        use dashmap::mapref::entry::Entry;
        let key = (peer_addr, stream_id);
        // Check and act under the key's entry lock, so a concurrent
        // `claim_or_wait` has either already parked the waiter we deliver to,
        // or will find our orphan (#5731).
        match self.slots.entry(key) {
            Entry::Occupied(occupied) if matches!(occupied.get(), Slot::Waiter(..)) => {
                // A real stream arrived for this key; clear any stale failure
                // tombstone.
                self.take_failed_tombstone(&key);
                // A live waiter wants this stream, whatever an older abandoned
                // claim of the same key left behind.
                if matches!(occupied.get(), Slot::Waiter(tx, _) if !tx.is_closed()) {
                    self.abandoned.remove(&key);
                }
                // `remove` consumes the entry, releasing the shard lock before
                // the handle is sent.
                let Slot::Waiter(waiter, _) = occupied.remove() else {
                    unreachable!("the match guard checked for a waiter");
                };
                if let Err(Ok(handle)) = waiter.send(Ok(handle)) {
                    // The claimant closed its receiver between parking and now.
                    // In practice that is a claim timing out at this exact
                    // moment: it has released its `claimed_streams` entry, so a
                    // retried claim can pick the stream up. Go round again,
                    // which delivers to a newer waiter or parks the stream as
                    // an orphan. Each round removes one dead waiter, so this
                    // terminates.
                    tracing::debug!(
                        %peer_addr,
                        stream_id = %stream_id,
                        "Waiter gone before delivery; re-registering stream"
                    );
                    self.register_orphan(peer_addr, stream_id, handle);
                } else {
                    tracing::debug!(
                        %peer_addr,
                        stream_id = %stream_id,
                        "Delivered stream to waiting operation"
                    );
                }
            }
            // A duplicate registration replaces the earlier orphan, as before.
            Entry::Occupied(mut occupied) => {
                self.take_failed_tombstone(&key);
                occupied.insert(Slot::Orphan(handle, Instant::now()));
            }
            Entry::Vacant(vacant) => {
                self.take_failed_tombstone(&key);
                // Its claimant gave up (`abandon_claim`) and nobody has claimed
                // the key since (a new claim clears the mark): cancel the
                // stream rather than park an orphan nobody can claim.
                if self.abandoned.remove(&key).is_some() {
                    drop(vacant);
                    tracing::debug!(
                        %peer_addr,
                        stream_id = %stream_id,
                        "Stream arrived for an abandoned claim; cancelling it"
                    );
                    handle.cancel();
                    return;
                }
                tracing::debug!(
                    %peer_addr,
                    stream_id = %stream_id,
                    "Registered orphan stream (metadata not yet received)"
                );
                vacant.insert(Slot::Orphan(handle, Instant::now()));
            }
        }
    }

    /// Try to claim an orphan stream, or register to wait for it.
    ///
    /// This method is atomic with respect to deduplication: if the stream has
    /// already been claimed (e.g., via embedded metadata in fragment #1),
    /// returns `AlreadyClaimed` immediately without waiting.
    ///
    /// If the stream is already registered as an orphan, returns it immediately.
    /// Otherwise, waits up to `timeout` for the stream to arrive.
    ///
    /// # Errors
    ///
    /// - `OrphanStreamError::AlreadyClaimed` if another caller already claimed
    ///   this stream (deduplication).
    /// - `OrphanStreamError::Timeout` if the stream does not arrive within the
    ///   timeout period.
    /// - `OrphanStreamError::Refused` if the transport refused or aborted the
    ///   inbound stream before announcement.
    /// - `OrphanStreamError::Disconnected` if the peer's connection dropped
    ///   while waiting for the stream.
    /// - `OrphanStreamError::WaiterCancelled` if the waiter channel closed
    ///   locally.
    ///
    /// `peer_addr` is the remote address of the peer that sent this stream,
    /// used to scope lookups and prevent StreamId collisions across peers.
    pub async fn claim_or_wait(
        &self,
        peer_addr: SocketAddr,
        stream_id: StreamId,
        timeout: Duration,
    ) -> Result<IncomingStream, OrphanStreamError> {
        use dashmap::mapref::entry::Entry;
        let key = (peer_addr, stream_id);
        // Snapshot the peer's current connection generation before recording
        // the claim or taking the slot lock, so a drop of an older connection
        // does not cancel this claim or its waiter.
        let peer_gen = self
            .peer_conns
            .get(&peer_addr)
            .map(|state| state.latest_gen)
            .unwrap_or(0);
        let claim = Claim {
            claimed_at: Instant::now(),
            conn_gen: peer_gen,
        };

        // Atomic dedup: try to insert into claimed_streams. If already present,
        // another caller already claimed this stream.
        match self.claimed_streams.entry(key) {
            Entry::Occupied(mut earlier) if earlier.get().is_expired(claim.claimed_at) => {
                earlier.insert(claim);
            }
            Entry::Occupied(_) => {
                tracing::debug!(
                    %peer_addr,
                    stream_id = %stream_id,
                    "Stream already claimed (dedup)"
                );
                return Err(OrphanStreamError::AlreadyClaimed);
            }
            Entry::Vacant(entry) => {
                entry.insert(claim);
            }
        }

        // Take the orphan, observe a fail-fast tombstone, or park a waiter,
        // under the key's entry lock (the same lock `register_orphan` and
        // `fail_stream` hold, so the two cannot miss each other; #5731).
        let slot = self.slots.entry(key);
        // This claim wants the stream: a mark left by an earlier abandoned
        // claim of the same key no longer applies. Cleared under the entry
        // lock, so a concurrent `register_orphan` sees the mark gone and this
        // claim's waiter or its orphan, never the mark alone.
        self.abandoned.remove(&key);
        let rx = match slot {
            Entry::Occupied(occupied) if matches!(occupied.get(), Slot::Orphan(..)) => {
                self.take_failed_tombstone(&key);
                let Slot::Orphan(handle, _) = occupied.remove() else {
                    unreachable!("the match guard checked for an orphan");
                };
                tracing::debug!(
                    %peer_addr,
                    stream_id = %stream_id,
                    "Claimed orphan stream immediately"
                );
                return Ok(handle);
            }
            // A LIVE waiter here means another claimant got past the
            // `claimed_streams` dedup, which is possible once that map has
            // forgotten the claim. Never displace it: that claimant keeps the
            // stream, and this one is the duplicate.
            Entry::Occupied(occupied) if matches!(occupied.get(), Slot::Waiter(tx, _) if !tx.is_closed()) =>
            {
                tracing::debug!(
                    %peer_addr,
                    stream_id = %stream_id,
                    "Stream already has a live waiter (dedup)"
                );
                return Err(OrphanStreamError::AlreadyClaimed);
            }
            // A dead waiter, left by a claim whose future was dropped
            // mid-wait: check for a fail-fast tombstone, else replace it.
            Entry::Occupied(mut occupied) => {
                if let Some((err, _)) = self.take_failed_tombstone(&key) {
                    occupied.remove();
                    self.release_claim(&key, claim);
                    tracing::debug!(
                        %peer_addr,
                        stream_id = %stream_id,
                        error = %err,
                        "Failing stream claim immediately from transport tombstone"
                    );
                    return Err(err);
                }
                let (tx, rx) = oneshot::channel();
                occupied.insert(Slot::Waiter(tx, peer_gen));
                rx
            }
            Entry::Vacant(vacant) => {
                if let Some((err, _)) = self.take_failed_tombstone(&key) {
                    drop(vacant);
                    self.release_claim(&key, claim);
                    tracing::debug!(
                        %peer_addr,
                        stream_id = %stream_id,
                        error = %err,
                        "Failing stream claim immediately from transport tombstone"
                    );
                    return Err(err);
                }
                let (tx, rx) = oneshot::channel();
                vacant.insert(Slot::Waiter(tx, peer_gen));
                rx
            }
        };

        tracing::debug!(
            %peer_addr,
            stream_id = %stream_id,
            timeout_ms = timeout.as_millis(),
            "Waiting for stream to arrive"
        );

        // Wait with timeout. `rx` is borrowed, not moved, so that on timeout
        // we can close it and pick up a handle `register_orphan` sent in the
        // instant after the timer fired; otherwise that handle is dropped with
        // the receiver and the stream is lost. Closing also makes our waiter
        // read as closed, which `remove_waiter` relies on.
        let mut rx = rx;
        match tokio::time::timeout(timeout, &mut rx).await {
            Ok(Ok(Ok(handle))) => {
                tracing::debug!(
                    %peer_addr,
                    stream_id = %stream_id,
                    "Stream arrived while waiting"
                );
                Ok(handle)
            }
            Ok(Ok(Err(err))) => {
                self.release_claim(&key, claim);
                tracing::debug!(
                    %peer_addr,
                    stream_id = %stream_id,
                    error = %err,
                    "Stream claim failed fast while waiting"
                );
                Err(err)
            }
            Ok(Err(_)) => {
                // Sender was dropped (shouldn't happen in normal operation)
                self.remove_waiter(&key);
                // Remove our claim so a retry is possible
                self.release_claim(&key, claim);
                tracing::warn!(
                    %peer_addr,
                    stream_id = %stream_id,
                    "Stream waiter cancelled unexpectedly"
                );
                Err(OrphanStreamError::WaiterCancelled)
            }
            Err(_) => {
                // Timeout expired
                rx.close();
                match rx.try_recv() {
                    Ok(Ok(handle)) => {
                        tracing::debug!(
                            %peer_addr,
                            stream_id = %stream_id,
                            "Stream arrived as the claim timed out"
                        );
                        return Ok(handle);
                    }
                    Ok(Err(err)) => {
                        self.release_claim(&key, claim);
                        tracing::debug!(
                            %peer_addr,
                            stream_id = %stream_id,
                            error = %err,
                            "Stream failed fast as the claim timed out"
                        );
                        return Err(err);
                    }
                    Err(_) => {}
                }
                self.remove_waiter(&key);
                // Remove our claim so a retry is possible
                self.release_claim(&key, claim);
                tracing::warn!(
                    %peer_addr,
                    stream_id = %stream_id,
                    timeout_ms = timeout.as_millis(),
                    "Timeout waiting for stream"
                );
                Err(OrphanStreamError::Timeout)
            }
        }
    }

    /// Forget `claim` so that `key` can be claimed again. A newer claim of the
    /// key, made once this one was forgotten, is left alone.
    fn release_claim(&self, key: &StreamKey, claim: Claim) {
        self.claimed_streams
            .remove_if(key, |_, current| *current == claim);
    }

    /// Remove this claim's own waiter from `key` once its receiver is gone.
    ///
    /// Only a closed waiter is removed: ours is closed by the time this runs
    /// (its receiver was dropped with the timed-out wait, or its sender was
    /// already taken). An orphan, or another claimant's live waiter, at the
    /// same key is left alone.
    fn remove_waiter(&self, key: &StreamKey) {
        self.slots.remove_if(
            key,
            |_, slot| matches!(slot, Slot::Waiter(tx, _) if tx.is_closed()),
        );
    }

    /// [`Self::register_orphan`] for tests that build a UDP `StreamHandle`
    /// directly.
    #[cfg(test)]
    pub(crate) fn register_test_orphan(
        &self,
        peer_addr: SocketAddr,
        stream_id: StreamId,
        handle: impl Into<IncomingStream>,
    ) {
        self.register_orphan(peer_addr, stream_id, handle.into());
    }

    /// Cancel the unclaimed orphans among `streams` from `peer_addr` when the
    /// connection that received them is gone. Each is matched by buffer, so
    /// a stream with the same key from another connection is left alone, as
    /// are claimed streams. Parked waiters belonging to the dropped connection
    /// are woken separately by [`Self::cancel_peer_waiters`]. A cancelled
    /// orphan stays in place until the next `gc_expired` (within its 5 s
    /// interval), so a claim in that window gets it already cancelled instead
    /// of parking a waiter until the claim timeout; its buffer is held,
    /// uncharged, for that window.
    pub fn cancel_unclaimed(
        &self,
        peer_addr: SocketAddr,
        streams: impl IntoIterator<Item = (StreamId, StreamIdentity)>,
    ) {
        for (stream_id, identity) in streams {
            if let Some(slot) = self.slots.get(&(peer_addr, stream_id)) {
                if let Slot::Orphan(handle, _) = slot.value() {
                    if handle.is(&identity) {
                        handle.cancel();
                    }
                }
            }
        }
    }

    /// Should be called periodically to clean up orphan streams that were
    /// never claimed. Each expired stream's handle is cancelled. A stream the
    /// transport already cancelled (evicted) is dropped at once, so its
    /// buffer, and the memory charged for it, is not kept until expiry.
    pub fn gc_expired(&self) {
        let now = Instant::now();
        let mut expired_count = 0;

        self.slots
            .retain(|(peer_addr, stream_id), slot| match slot {
                Slot::Orphan(handle, created) => {
                    if handle.is_cancelled() {
                        expired_count += 1;
                        false
                    } else if now.duration_since(*created) > ORPHAN_STREAM_TIMEOUT {
                        tracing::debug!(
                            %peer_addr,
                            stream_id = %stream_id,
                            age_secs = now.duration_since(*created).as_secs(),
                            "Garbage collecting expired orphan stream"
                        );
                        handle.cancel();
                        expired_count += 1;
                        false
                    } else {
                        true
                    }
                }
                // A claim removes its own waiter when it times out or is
                // cancelled, but not when its future is dropped mid-wait
                // (task abort, shutdown). Collect those dead waiters here.
                Slot::Waiter(tx, _) => !tx.is_closed(),
            });

        self.claimed_streams
            .retain(|_, claim| !claim.is_expired(now));
        self.trim_claims();

        // A stream not yet arrived for an abandoned claim is not coming.
        self.abandoned
            .retain(|_, at| now.duration_since(*at) <= ORPHAN_STREAM_TIMEOUT);

        // Expire old fail-fast tombstones so the map stays bounded in age.
        self.retain_failed_tombstones(|_, at| now.duration_since(at) <= ORPHAN_STREAM_TIMEOUT);

        if expired_count > 0 {
            tracing::info!(
                expired_count,
                remaining = self.orphan_count(),
                "Garbage collected expired orphan streams"
            );
        }
    }

    /// Forget the oldest claims beyond [`MAX_CLAIMED_STREAMS`].
    fn trim_claims(&self) {
        if self.claimed_streams.len() <= MAX_CLAIMED_STREAMS {
            return;
        }
        let mut claims: Vec<(StreamKey, Claim)> = self
            .claimed_streams
            .iter()
            .map(|entry| (*entry.key(), *entry.value()))
            .collect();
        let excess = claims.len().saturating_sub(MAX_CLAIMED_STREAMS);
        if excess == 0 {
            return;
        }
        claims.select_nth_unstable_by_key(excess - 1, |(_, claim)| claim.claimed_at);
        for (key, claim) in &claims[..excess] {
            self.release_claim(key, *claim);
        }
        tracing::info!(
            forgotten = excess,
            kept = MAX_CLAIMED_STREAMS,
            "Too many recent stream claims; forgot the oldest"
        );
    }

    /// Returns the number of orphan streams currently registered.
    pub(crate) fn orphan_count(&self) -> usize {
        self.slots
            .iter()
            .filter(|slot| matches!(slot.value(), Slot::Orphan(..)))
            .count()
    }

    /// Returns the number of waiters currently registered.
    #[cfg(test)]
    pub fn waiter_count(&self) -> usize {
        self.slots
            .iter()
            .filter(|slot| matches!(slot.value(), Slot::Waiter(..)))
            .count()
    }

    /// Drop every registered waiter without delivering a stream, the way this
    /// node's side of a claim can go away: each waiting claim then ends with
    /// `WaiterCancelled`.
    #[cfg(test)]
    pub fn drop_waiters(&self) {
        self.slots
            .retain(|_, slot| !matches!(slot, Slot::Waiter(..)));
    }

    /// Start the background GC task for expired orphan streams.
    ///
    /// This spawns a task that runs periodically to clean up orphan streams
    /// that were never claimed. Should be called once after the registry is created.
    ///
    /// The task runs every 5 seconds and removes streams older than `ORPHAN_STREAM_TIMEOUT`.
    pub fn start_gc_task(registry: std::sync::Arc<Self>) -> tokio::task::JoinHandle<()> {
        use crate::config::GlobalExecutor;

        GlobalExecutor::spawn(Self::gc_task(registry))
    }

    /// Background task to periodically garbage collect expired orphan streams.
    async fn gc_task(registry: std::sync::Arc<Self>) {
        use crate::config::GlobalRng;

        // Add random initial delay to prevent synchronized GC across peers
        let initial_delay = Duration::from_secs(GlobalRng::random_range(5u64..=15u64));
        tokio::time::sleep(initial_delay).await;

        const GC_INTERVAL: Duration = Duration::from_secs(5);
        let mut interval = tokio::time::interval(GC_INTERVAL);

        tracing::debug!("Orphan stream GC task started");

        loop {
            interval.tick().await;
            registry.gc_expired();
        }
    }
}

impl crate::transport::InboundStreamRegistry for OrphanStreamRegistry {
    fn register_inbound_stream(
        &self,
        peer_addr: SocketAddr,
        stream_id: StreamId,
        stream: IncomingStream,
    ) {
        self.register_orphan(peer_addr, stream_id, stream);
    }

    fn fail_inbound_stream(&self, peer_addr: SocketAddr, stream_id: StreamId) {
        self.fail_stream(peer_addr, stream_id, OrphanStreamError::Refused);
    }

    fn register_connection(&self, peer_addr: SocketAddr) -> u64 {
        OrphanStreamRegistry::register_connection(self, peer_addr)
    }

    fn cancel_unclaimed_streams(
        &self,
        peer_addr: SocketAddr,
        streams: &mut dyn Iterator<Item = (StreamId, StreamIdentity)>,
    ) {
        self.cancel_unclaimed(peer_addr, streams);
    }

    fn cancel_peer_waiters(&self, peer_addr: SocketAddr, conn_gen: u64) {
        OrphanStreamRegistry::cancel_peer_waiters(self, peer_addr, conn_gen);
    }
}

impl Default for OrphanStreamRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Errors that can occur when claiming a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrphanStreamError {
    /// Timeout waiting for stream to arrive.
    Timeout,
    /// Waiter was cancelled (sender dropped unexpectedly).
    WaiterCancelled,
    /// Stream was already claimed by another caller (deduplication).
    AlreadyClaimed,
    /// Inbound stream was refused or failed by the transport before registration.
    Refused,
    /// Peer connection closed before the expected stream arrived.
    Disconnected,
}

impl std::fmt::Display for OrphanStreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OrphanStreamError::Timeout => write!(f, "timeout waiting for stream"),
            OrphanStreamError::WaiterCancelled => write!(f, "stream waiter was cancelled"),
            OrphanStreamError::AlreadyClaimed => write!(f, "stream already claimed (duplicate)"),
            OrphanStreamError::Refused => write!(f, "inbound stream was refused by transport"),
            OrphanStreamError::Disconnected => write!(f, "peer disconnected before stream arrived"),
        }
    }
}

impl std::error::Error for OrphanStreamError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::GlobalExecutor;

    /// A claim dropped mid-wait and then abandoned leaves no waiter, and the
    /// stream that arrives later is cancelled at once rather than parked as an
    /// orphan no one can claim.
    #[tokio::test]
    async fn an_abandoned_claim_cancels_the_stream_when_it_arrives() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let stream_id = StreamId::next();
        let claim = {
            let registry = std::sync::Arc::clone(&registry);
            tokio::spawn(async move {
                registry
                    .claim_or_wait(dummy_addr(), stream_id, STREAM_CLAIM_TIMEOUT)
                    .await
            })
        };
        tokio::time::sleep(WAITER_REGISTRATION_DELAY).await;
        assert_eq!(registry.waiter_count(), 1, "premise");
        claim.abort();
        assert!(
            claim.await.expect_err("aborted").is_cancelled(),
            "premise: the claim future was dropped mid-wait"
        );

        registry.abandon_claim(dummy_addr(), stream_id);
        assert_eq!(registry.waiter_count(), 0, "the dead waiter is removed");

        let late = make_test_handle(stream_id);
        registry.register_test_orphan(dummy_addr(), stream_id, late.clone());
        assert!(late.is_cancelled(), "the late stream is cancelled");
        assert_eq!(registry.orphan_count(), 0, "and not parked as an orphan");

        // The mark is used up: an unrelated later stream on the key parks.
        let next = make_test_handle(stream_id);
        registry.register_test_orphan(dummy_addr(), stream_id, next.clone());
        assert!(!next.is_cancelled());
    }

    /// An abandoned claim's mark must not cancel a stream that a LATER claim of
    /// the same key is waiting for. `claimed_streams` forgets old claims, after
    /// which the key can be claimed again.
    #[tokio::test]
    async fn a_new_claim_of_an_abandoned_key_receives_its_stream() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let stream_id = StreamId::next();
        let claim = |registry: &std::sync::Arc<OrphanStreamRegistry>| {
            let registry = std::sync::Arc::clone(registry);
            tokio::spawn(async move {
                registry
                    .claim_or_wait(dummy_addr(), stream_id, STREAM_CLAIM_TIMEOUT)
                    .await
            })
        };

        // Claimant A waits, is dropped mid-wait, and abandons: the key is marked.
        let a = claim(&registry);
        tokio::time::sleep(WAITER_REGISTRATION_DELAY).await;
        a.abort();
        assert!(a.await.expect_err("aborted").is_cancelled());
        registry.abandon_claim(dummy_addr(), stream_id);
        assert!(registry.abandoned.contains_key(&(dummy_addr(), stream_id)));

        // Once A's claim is forgotten, claimant B can claim the same key.
        registry.claimed_streams.clear();
        let b = claim(&registry);
        tokio::time::sleep(WAITER_REGISTRATION_DELAY).await;
        assert_eq!(registry.waiter_count(), 1, "premise: B is waiting");

        let stream = make_test_handle(stream_id);
        registry.register_test_orphan(dummy_addr(), stream_id, stream.clone());
        let got = tokio::time::timeout(Duration::from_secs(1), b)
            .await
            .expect("B is answered at once, not after its claim timeout")
            .expect("join")
            .expect("B receives the stream");
        assert!(!got.is_cancelled(), "B's stream must not be cancelled");
        assert!(!stream.is_cancelled());
        assert!(
            !registry.abandoned.contains_key(&(dummy_addr(), stream_id)),
            "the stale mark is gone"
        );
    }

    /// A stream that arrived between the dropped claim and the abandonment is
    /// cancelled and removed; a live waiter of another claimant is left alone.
    #[tokio::test]
    async fn abandoning_cancels_an_arrived_orphan_and_spares_a_live_waiter() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let arrived_id = StreamId::next();
        let arrived = make_test_handle(arrived_id);
        registry.register_test_orphan(dummy_addr(), arrived_id, arrived.clone());
        registry.abandon_claim(dummy_addr(), arrived_id);
        assert!(arrived.is_cancelled());
        assert_eq!(registry.orphan_count(), 0);

        let awaited_id = StreamId::next();
        let waiter = {
            let registry = std::sync::Arc::clone(&registry);
            tokio::spawn(async move {
                registry
                    .claim_or_wait(dummy_addr(), awaited_id, STREAM_CLAIM_TIMEOUT)
                    .await
            })
        };
        tokio::time::sleep(WAITER_REGISTRATION_DELAY).await;
        registry.abandon_claim(dummy_addr(), awaited_id);
        assert_eq!(registry.waiter_count(), 1, "a live waiter is not removed");
        let delivered = make_test_handle(awaited_id);
        registry.register_test_orphan(dummy_addr(), awaited_id, delivered.clone());
        let got = waiter
            .await
            .expect("join")
            .expect("the live waiter gets its stream");
        assert!(!got.is_cancelled());
    }

    /// Small delay to allow async waiter registration before asserting.
    const WAITER_REGISTRATION_DELAY: Duration = Duration::from_millis(50);

    /// Age to use when simulating an expired orphan for GC tests.
    const EXPIRED_ORPHAN_AGE: Duration = Duration::from_secs(60);

    fn dummy_addr() -> SocketAddr {
        "127.0.0.1:9000".parse().unwrap()
    }

    fn dummy_addr_2() -> SocketAddr {
        "127.0.0.2:9000".parse().unwrap()
    }

    // Helper to create a test StreamHandle
    fn make_test_handle(stream_id: StreamId) -> StreamHandle {
        StreamHandle::new(stream_id, 1000)
    }

    #[test]
    fn test_orphan_registry_new() {
        let registry = OrphanStreamRegistry::new();
        assert_eq!(registry.orphan_count(), 0);
        assert_eq!(registry.waiter_count(), 0);
    }

    #[tokio::test]
    async fn test_orphan_claim_immediate() {
        let registry = OrphanStreamRegistry::new();
        let stream_id = StreamId::next();
        let handle = make_test_handle(stream_id);
        let addr = dummy_addr();

        // Register orphan
        registry.register_test_orphan(addr, stream_id, handle);
        assert_eq!(registry.orphan_count(), 1);

        // Claim immediately
        let claimed = registry
            .claim_or_wait(addr, stream_id, Duration::from_secs(1))
            .await;
        assert!(claimed.is_ok());
        assert_eq!(registry.orphan_count(), 0);
    }

    #[tokio::test]
    async fn test_orphan_wait_then_register() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let stream_id = StreamId::next();
        let addr = dummy_addr();

        // Start waiting in background
        let registry_clone = registry.clone();
        let waiter = GlobalExecutor::spawn(async move {
            registry_clone
                .claim_or_wait(addr, stream_id, Duration::from_secs(5))
                .await
        });

        // Small delay to ensure waiter is registered
        tokio::time::sleep(WAITER_REGISTRATION_DELAY).await;
        assert_eq!(registry.waiter_count(), 1);

        // Register orphan (should deliver to waiter)
        let handle = make_test_handle(stream_id);
        registry.register_test_orphan(addr, stream_id, handle);

        // Waiter should succeed
        let result = waiter.await.unwrap();
        assert!(result.is_ok());
        assert_eq!(registry.waiter_count(), 0);
    }

    #[tokio::test]
    async fn test_duplicate_claim_returns_already_claimed() {
        let registry = OrphanStreamRegistry::new();
        let stream_id = StreamId::next();
        let handle = make_test_handle(stream_id);
        let addr = dummy_addr();

        // Register and claim once
        registry.register_test_orphan(addr, stream_id, handle);
        let result = registry
            .claim_or_wait(addr, stream_id, Duration::from_secs(1))
            .await;
        assert!(result.is_ok());

        // Second claim should return AlreadyClaimed immediately (no timeout wait)
        let result = registry
            .claim_or_wait(addr, stream_id, Duration::from_secs(5))
            .await;
        assert!(matches!(result, Err(OrphanStreamError::AlreadyClaimed)));
    }

    #[tokio::test]
    async fn test_orphan_timeout() {
        let registry = OrphanStreamRegistry::new();
        let stream_id = StreamId::next();
        let addr = dummy_addr();

        // Try to claim non-existent stream with short timeout
        let result = registry
            .claim_or_wait(addr, stream_id, WAITER_REGISTRATION_DELAY)
            .await;

        assert!(matches!(result, Err(OrphanStreamError::Timeout)));
        // The timed-out claim removed its own waiter and released its claim,
        // so a retry is not refused as a duplicate.
        assert_eq!(registry.waiter_count(), 0);
        assert!(!registry.claimed_streams.contains_key(&(addr, stream_id)));
    }

    #[test]
    fn test_gc_expired() {
        let registry = OrphanStreamRegistry::new();
        let stream_id = StreamId::next();
        let handle = make_test_handle(stream_id);
        let addr = dummy_addr();

        // Insert with fake old timestamp by directly manipulating
        registry.slots.insert(
            (addr, stream_id),
            Slot::Orphan(handle.into(), Instant::now() - EXPIRED_ORPHAN_AGE),
        );

        assert_eq!(registry.orphan_count(), 1);

        // GC should remove expired stream
        registry.gc_expired();
        assert_eq!(registry.orphan_count(), 0);
    }

    #[test]
    fn test_gc_preserves_fresh() {
        let registry = OrphanStreamRegistry::new();
        let stream_id = StreamId::next();
        let handle = make_test_handle(stream_id);
        let addr = dummy_addr();

        // Register fresh orphan
        registry.register_test_orphan(addr, stream_id, handle);
        assert_eq!(registry.orphan_count(), 1);

        // GC should preserve fresh stream
        registry.gc_expired();
        assert_eq!(registry.orphan_count(), 1);
    }

    /// An orphan the transport has cancelled (evicted) is dropped on the next
    /// GC, however fresh, so its buffer is not held until expiry.
    #[test]
    fn test_gc_drops_cancelled_orphans() {
        let registry = OrphanStreamRegistry::new();
        let stream_id = StreamId::next();
        let handle = make_test_handle(stream_id);
        registry.register_test_orphan(dummy_addr(), stream_id, handle.clone());
        handle.cancel();
        registry.gc_expired();
        assert_eq!(registry.orphan_count(), 0);
    }

    /// `cancel_unclaimed` cancels only the closing connection's own
    /// unclaimed orphans, matched by buffer: not another peer's stream, not a
    /// replacement connection's stream under the same key, not a claimed
    /// stream, and not a waiter. A claim after the cancel gets the stream
    /// already cancelled at once, and GC then drops the slot.
    #[tokio::test]
    async fn test_cancel_unclaimed_cancels_only_that_connections_orphans() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let timeout = Duration::from_secs(1);

        let mine = StreamId::next();
        let mine_handle = make_test_handle(mine);
        registry.register_test_orphan(dummy_addr(), mine, mine_handle.clone());

        let elsewhere = make_test_handle(mine);
        registry.register_test_orphan(dummy_addr_2(), mine, elsewhere.clone());

        // The old connection's stream was replaced under the same key.
        let reused = StreamId::next();
        let old_handle = make_test_handle(reused);
        let replacement = make_test_handle(reused);
        registry.register_test_orphan(dummy_addr(), reused, replacement.clone());

        let claimed = StreamId::next();
        let claimed_handle = make_test_handle(claimed);
        registry.register_test_orphan(dummy_addr(), claimed, claimed_handle.clone());
        registry
            .claim_or_wait(dummy_addr(), claimed, timeout)
            .await
            .unwrap();

        let awaited = StreamId::next();
        let waiter = {
            let registry = std::sync::Arc::clone(&registry);
            tokio::spawn(
                async move { registry.claim_or_wait(dummy_addr(), awaited, timeout).await },
            )
        };
        tokio::task::yield_now().await;
        assert_eq!(registry.waiter_count(), 1, "premise");

        let awaited_handle = make_test_handle(awaited);
        registry.cancel_unclaimed(
            dummy_addr(),
            [
                (mine, IncomingStream::from(mine_handle.clone()).identity()),
                (reused, IncomingStream::from(old_handle.clone()).identity()),
                (
                    claimed,
                    IncomingStream::from(claimed_handle.clone()).identity(),
                ),
                (
                    awaited,
                    IncomingStream::from(awaited_handle.clone()).identity(),
                ),
            ],
        );
        assert!(mine_handle.is_cancelled());
        assert!(!elsewhere.is_cancelled(), "another peer's stream");
        assert!(
            !replacement.is_cancelled(),
            "a replacement connection's stream"
        );
        assert!(!claimed_handle.is_cancelled(), "a claimed stream");
        assert_eq!(registry.waiter_count(), 1, "the waiter is left alone");

        // A late claim gets the stream already cancelled, without waiting.
        let late = tokio::time::timeout(
            Duration::from_millis(10),
            registry.claim_or_wait(dummy_addr(), mine, timeout),
        )
        .await
        .expect("no wait")
        .expect("claimed");
        assert!(late.is_cancelled());

        // GC drops cancelled orphans.
        let gone = StreamId::next();
        let gone_handle = make_test_handle(gone);
        registry.register_test_orphan(dummy_addr(), gone, gone_handle.clone());
        registry.cancel_unclaimed(
            dummy_addr(),
            [(gone, IncomingStream::from(gone_handle.clone()).identity())],
        );
        let before = registry.orphan_count();
        registry.gc_expired();
        assert_eq!(registry.orphan_count(), before - 1);

        registry.register_test_orphan(dummy_addr(), awaited, awaited_handle);
        assert!(
            waiter.await.unwrap().is_ok(),
            "the waiter still gets its stream"
        );
    }

    /// Regression for #5731: `claim_or_wait` (operations layer, metadata
    /// arrived) and `register_orphan` (transport layer, first fragment
    /// arrived) run on different tasks. When they checked and inserted into
    /// two separate maps, both could miss each other — the claim saw no
    /// orphan and parked a waiter while the transport saw no waiter and
    /// parked an orphan — stranding the stream until `STREAM_CLAIM_TIMEOUT`.
    /// A streaming PUT then hung for 60 s (`test_put_with_subscribe_flag`
    /// timed out). Race the two calls from two OS threads, many times; every
    /// claim must get the stream, never time out.
    #[test]
    fn test_concurrent_claim_and_register_never_strand_the_stream() {
        const ITERATIONS: usize = 5_000;
        const CLAIM_TIMEOUT: Duration = Duration::from_secs(2);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        for iteration in 0..ITERATIONS {
            let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
            let stream_id = StreamId::next();
            let addr = dummy_addr();
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

            let transport = {
                let registry = registry.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    registry.register_test_orphan(addr, stream_id, make_test_handle(stream_id));
                })
            };
            let claimed = rt.block_on(async {
                barrier.wait();
                registry.claim_or_wait(addr, stream_id, CLAIM_TIMEOUT).await
            });
            transport.join().unwrap();

            assert!(
                claimed.is_ok(),
                "iteration {iteration}: claim raced register_orphan and lost the stream: \
                 {claimed:?} (orphans={}, waiters={})",
                registry.orphan_count(),
                registry.waiter_count()
            );
            assert_eq!(registry.orphan_count(), 0, "iteration {iteration}");
            assert_eq!(registry.waiter_count(), 0, "iteration {iteration}");
        }
    }

    /// `gc_expired` forgets the oldest claims once there are more than its
    /// cap, so a duplicate claim can get past dedup while the first claimant
    /// is still parked. It must not displace that live waiter: the duplicate
    /// gets `AlreadyClaimed` and the original claimant still receives the
    /// stream.
    #[tokio::test]
    async fn test_duplicate_claim_never_displaces_live_waiter() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let stream_id = StreamId::next();
        let addr = dummy_addr();

        let first = {
            let registry = registry.clone();
            GlobalExecutor::spawn(async move {
                registry
                    .claim_or_wait(addr, stream_id, Duration::from_secs(5))
                    .await
            })
        };
        // Wait until the first claim has actually parked its waiter.
        tokio::time::timeout(Duration::from_secs(5), async {
            while registry.waiter_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first claim never parked a waiter");

        // What gc_expired's trim to its cap can do to the live claim.
        registry.claimed_streams.clear();
        let duplicate = registry
            .claim_or_wait(addr, stream_id, Duration::from_secs(5))
            .await;
        assert!(matches!(duplicate, Err(OrphanStreamError::AlreadyClaimed)));
        assert_eq!(registry.waiter_count(), 1, "live waiter must survive");

        registry.register_test_orphan(addr, stream_id, make_test_handle(stream_id));
        assert!(first.await.unwrap().is_ok());
        assert_eq!(registry.waiter_count(), 0);
        assert_eq!(registry.orphan_count(), 0);
    }

    /// A stream arriving for a waiter whose claim is timing out (receiver
    /// closed, `claimed_streams` entry released) is kept as an orphan for a
    /// retried claim, not discarded.
    #[tokio::test]
    async fn test_stream_for_dead_waiter_is_kept_for_retry() {
        let registry = OrphanStreamRegistry::new();
        let stream_id = StreamId::next();
        let addr = dummy_addr();

        let (tx, rx) = oneshot::channel();
        drop(rx);
        registry
            .slots
            .insert((addr, stream_id), Slot::Waiter(tx, 0));

        registry.register_test_orphan(addr, stream_id, make_test_handle(stream_id));
        assert_eq!(registry.waiter_count(), 0);
        assert_eq!(registry.orphan_count(), 1);

        let retried = registry
            .claim_or_wait(addr, stream_id, Duration::from_secs(1))
            .await;
        assert!(retried.is_ok());
    }

    /// A timed-out claim cleans up only its own dead waiter; GC collects dead
    /// waiters left by claims dropped mid-wait, and keeps live ones.
    #[tokio::test]
    async fn test_waiter_cleanup_removes_only_dead_waiters() {
        let registry = OrphanStreamRegistry::new();
        let addr = dummy_addr();

        // Timeout cleanup must leave an orphan at the key alone.
        let orphan_id = StreamId::next();
        registry.slots.insert(
            (addr, orphan_id),
            Slot::Orphan(make_test_handle(orphan_id).into(), Instant::now()),
        );
        registry.remove_waiter(&(addr, orphan_id));
        assert_eq!(registry.orphan_count(), 1);

        let dead_id = StreamId::next();
        let (dead_tx, dead_rx) = oneshot::channel();
        drop(dead_rx);
        registry
            .slots
            .insert((addr, dead_id), Slot::Waiter(dead_tx, 0));

        let live_id = StreamId::next();
        let (live_tx, _live_rx) = oneshot::channel();
        registry
            .slots
            .insert((addr, live_id), Slot::Waiter(live_tx, 0));

        registry.remove_waiter(&(addr, live_id));
        assert_eq!(
            registry.waiter_count(),
            2,
            "a live waiter is not ours to remove"
        );

        registry.gc_expired();
        assert_eq!(
            registry.waiter_count(),
            1,
            "GC collects only the dead waiter"
        );
        assert!(registry.slots.contains_key(&(addr, live_id)));
        assert_eq!(registry.orphan_count(), 1);
    }

    #[tokio::test]
    async fn test_different_peers_same_stream_id_no_collision() {
        let registry = OrphanStreamRegistry::new();
        let stream_id = StreamId::next();
        let addr_a = dummy_addr();
        let addr_b = dummy_addr_2();

        let handle_a = make_test_handle(stream_id);
        let handle_b = make_test_handle(stream_id);

        // Two different peers register orphans with the SAME StreamId
        registry.register_test_orphan(addr_a, stream_id, handle_a);
        registry.register_test_orphan(addr_b, stream_id, handle_b);
        assert_eq!(registry.orphan_count(), 2);

        // Claiming from peer A should succeed
        let result_a = registry
            .claim_or_wait(addr_a, stream_id, Duration::from_secs(1))
            .await;
        assert!(result_a.is_ok());

        // Claiming from peer B should also succeed (not AlreadyClaimed)
        let result_b = registry
            .claim_or_wait(addr_b, stream_id, Duration::from_secs(1))
            .await;
        assert!(result_b.is_ok());

        assert_eq!(registry.orphan_count(), 0);
    }

    /// `fail_stream` wakes an already-parked waiter immediately with the typed
    /// error AND tombstones a not-yet-claimed stream so a late companion
    /// `ShortMessage` fails fast instead of waiting out `STREAM_CLAIM_TIMEOUT`,
    /// while capping the tombstone table at `MAX_FAILED_STREAMS`.
    #[tokio::test]
    async fn fail_stream_wakes_parked_waiter_and_tombstones_late_claim_bounded() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let addr = dummy_addr();

        // 1. Parked waiter wakes immediately with Refused.
        let parked_id = StreamId::next();
        let reg_clone = registry.clone();
        let waiter = tokio::spawn(async move {
            reg_clone
                .claim_or_wait(addr, parked_id, STREAM_CLAIM_TIMEOUT)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while registry.waiter_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("waiter must register");

        registry.fail_stream(addr, parked_id, OrphanStreamError::Refused);
        let res = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("fail_stream must wake parked waiter promptly")
            .expect("join");
        assert!(matches!(res, Err(OrphanStreamError::Refused)));
        assert_eq!(registry.waiter_count(), 0);

        // 2. Refusal arriving BEFORE metadata records a tombstone; subsequent
        //    claim_or_wait fails immediately without parking.
        let early_refused_id = StreamId::next();
        registry.fail_stream(addr, early_refused_id, OrphanStreamError::Refused);
        let res = tokio::time::timeout(
            Duration::from_secs(1),
            registry.claim_or_wait(addr, early_refused_id, STREAM_CLAIM_TIMEOUT),
        )
        .await
        .expect("tombstone must fail late claim immediately");
        assert!(matches!(res, Err(OrphanStreamError::Refused)));
        assert_eq!(registry.waiter_count(), 0);

        // 3. Existing orphan is NOT disturbed by a duplicate fail_stream.
        let existing_id = StreamId::next();
        let handle = make_test_handle(existing_id);
        registry.register_test_orphan(addr, existing_id, handle.clone());
        registry.fail_stream(addr, existing_id, OrphanStreamError::Refused);
        assert!(
            !handle.is_cancelled(),
            "fail_stream must not cancel an already-registered orphan"
        );
        let claimed = registry
            .claim_or_wait(addr, existing_id, Duration::from_secs(1))
            .await;
        assert!(claimed.is_ok());

        // 4. Tombstone capacity is strictly bounded by MAX_FAILED_STREAMS.
        let bounded_reg = OrphanStreamRegistry::new();
        for _ in 0..(MAX_FAILED_STREAMS + 128) {
            bounded_reg.fail_stream(addr, StreamId::next(), OrphanStreamError::Refused);
        }
        assert_eq!(
            bounded_reg.failed_streams.len(),
            MAX_FAILED_STREAMS,
            "failed_streams tombstone map must stay capped at MAX_FAILED_STREAMS"
        );
    }

    /// Dropping an old connection wakes waiters registered on that connection
    /// with `Disconnected` immediately, WITHOUT cancelling waiters registered
    /// after a fast reconnect on the same `SocketAddr`.
    #[tokio::test]
    async fn cancel_peer_waiters_wakes_dropped_conn_without_cancelling_reconnected_waiter() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let addr = dummy_addr();

        // Connection 1 attaches and registers a waiter.
        let gen1 = registry.register_connection(addr);
        let stream1 = StreamId::next();
        let reg1 = registry.clone();
        let waiter1 = tokio::spawn(async move {
            reg1.claim_or_wait(addr, stream1, STREAM_CLAIM_TIMEOUT)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while registry.waiter_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("waiter1 must register");

        // Fast reconnect on the SAME SocketAddr before connection 1 drops.
        let gen2 = registry.register_connection(addr);
        assert!(gen2 > gen1);
        let stream2 = StreamId::next();
        let reg2 = registry.clone();
        let waiter2 = tokio::spawn(async move {
            reg2.claim_or_wait(addr, stream2, STREAM_CLAIM_TIMEOUT)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while registry.waiter_count() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("waiter2 must register");

        // Connection 1 drops: waiter1 must wake immediately with Disconnected,
        // while waiter2 (from connection 2) MUST survive and receive its stream.
        registry.cancel_peer_waiters(addr, gen1);
        let res1 = tokio::time::timeout(Duration::from_secs(1), waiter1)
            .await
            .expect("old connection's waiter must wake promptly")
            .expect("join waiter1");
        assert!(matches!(res1, Err(OrphanStreamError::Disconnected)));
        assert_eq!(
            registry.waiter_count(),
            1,
            "reconnected connection's waiter must stay parked"
        );

        let handle2 = make_test_handle(stream2);
        registry.register_test_orphan(addr, stream2, handle2);
        let res2 = tokio::time::timeout(Duration::from_secs(1), waiter2)
            .await
            .expect("reconnected connection's waiter must receive its stream")
            .expect("join waiter2");
        assert!(res2.is_ok());

        // Connection 2 drops with a new waiter parked -> wakes with Disconnected
        // and cleans up peer_conns entry completely.
        let stream3 = StreamId::next();
        let reg3 = registry.clone();
        let waiter3 = tokio::spawn(async move {
            reg3.claim_or_wait(addr, stream3, STREAM_CLAIM_TIMEOUT)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while registry.waiter_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("waiter3 must register");

        registry.cancel_peer_waiters(addr, gen2);
        let res3 = tokio::time::timeout(Duration::from_secs(1), waiter3)
            .await
            .expect("connection 2 waiter must wake promptly on drop")
            .expect("join waiter3");
        assert!(matches!(res3, Err(OrphanStreamError::Disconnected)));
        assert!(
            !registry.peer_conns.contains_key(&addr),
            "peer_conns entry must be removed once active_conns reaches 0"
        );
    }

    /// Out-of-order / `hold_native` coexistence: when C1 (gen=1) and C2 (gen=2)
    /// coexist on the same `SocketAddr`, a waiter registered on C1 is tagged
    /// with `latest_gen = 2`. Dropping C2 first must NOT falsely cancel C1's
    /// live waiter, and dropping C1 later (when `remaining_active == 0`) MUST
    /// wake that waiter immediately instead of hanging for 60s. Other peers'
    /// waiters must never be affected.
    #[tokio::test]
    async fn cancel_peer_waiters_handles_hold_native_out_of_order_drop_and_isolates_peers() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let addr = dummy_addr();
        let other_addr = dummy_addr_2();

        let gen_c1 = registry.register_connection(addr);
        let gen_c2 = registry.register_connection(addr);
        let gen_other = registry.register_connection(other_addr);
        assert!(gen_c2 > gen_c1);

        // Waiter on C1 arrives while C2 is held beside C1 (tagged with latest_gen=gen_c2).
        let c1_stream = StreamId::next();
        let reg1 = registry.clone();
        let c1_waiter = tokio::spawn(async move {
            reg1.claim_or_wait(addr, c1_stream, STREAM_CLAIM_TIMEOUT)
                .await
        });

        // Unrelated peer's waiter must never be touched.
        let other_stream = StreamId::next();
        let reg_other = registry.clone();
        let other_waiter = tokio::spawn(async move {
            reg_other
                .claim_or_wait(other_addr, other_stream, STREAM_CLAIM_TIMEOUT)
                .await
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            while registry.waiter_count() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both waiters must register");

        // C2 (newest coexisting conn) drops first while C1 is still alive:
        // C1's waiter must survive!
        registry.cancel_peer_waiters(addr, gen_c2);
        tokio::task::yield_now().await;
        assert_eq!(
            registry.waiter_count(),
            2,
            "dropping newer coexisting C2 must not cancel C1's live waiter"
        );

        // Now C1 (last live connection for `addr`) drops: C1's waiter MUST wake
        // immediately with Disconnected even though its tag was gen_c2 > gen_c1.
        registry.cancel_peer_waiters(addr, gen_c1);
        let res = tokio::time::timeout(Duration::from_secs(1), c1_waiter)
            .await
            .expect("dropping last connection C1 must wake waiters tagged under latest_gen")
            .expect("join c1_waiter");
        assert!(matches!(res, Err(OrphanStreamError::Disconnected)));
        assert!(!registry.peer_conns.contains_key(&addr));

        // Retry on the same key after Disconnected must be allowed (claimed_streams cleared).
        let retry_handle = make_test_handle(c1_stream);
        registry.register_test_orphan(addr, c1_stream, retry_handle);
        assert!(
            registry
                .claim_or_wait(addr, c1_stream, Duration::from_secs(1))
                .await
                .is_ok(),
            "claim_or_wait must clear claimed_streams on Disconnected so retries work"
        );

        // Other peer's waiter is still untouched and receives its stream.
        assert_eq!(registry.waiter_count(), 1);
        registry.register_test_orphan(other_addr, other_stream, make_test_handle(other_stream));
        assert!(
            tokio::time::timeout(Duration::from_secs(1), other_waiter)
                .await
                .expect("other peer waiter wakes")
                .expect("join other_waiter")
                .is_ok()
        );
        registry.cancel_peer_waiters(other_addr, gen_other);
    }

    /// Deliver `stream_id` from `addr` and claim it, as an operation does.
    async fn deliver_and_claim(
        registry: &OrphanStreamRegistry,
        addr: SocketAddr,
        stream_id: StreamId,
    ) -> Result<IncomingStream, OrphanStreamError> {
        registry.register_test_orphan(addr, stream_id, make_test_handle(stream_id));
        registry
            .claim_or_wait(addr, stream_id, Duration::from_secs(1))
            .await
    }

    /// A node that restarts on the same address can send stream ids its
    /// previous run already used. The claims of the dropped connection must
    /// not make the new run's streams look like duplicates.
    #[tokio::test]
    async fn a_restarted_peer_can_reuse_a_claimed_stream_id() {
        let registry = OrphanStreamRegistry::new();
        let addr = dummy_addr();
        let stream_id = StreamId::next();

        let before = registry.register_connection(addr);
        assert!(deliver_and_claim(&registry, addr, stream_id).await.is_ok());
        registry.cancel_peer_waiters(addr, before);

        registry.register_connection(addr);
        let reused = deliver_and_claim(&registry, addr, stream_id).await;
        assert!(reused.is_ok(), "{:?}", reused.err());
    }

    /// The new connection can be up before the old one is dropped. The drop
    /// then forgets the old connection's claims only: not the new
    /// connection's, and not another peer's.
    #[tokio::test]
    async fn dropping_a_replaced_connection_forgets_only_its_own_claims() {
        let registry = OrphanStreamRegistry::new();
        let addr = dummy_addr();
        let other_addr = dummy_addr_2();
        let (old_id, new_id) = (StreamId::next(), StreamId::next());

        let old = registry.register_connection(addr);
        registry.register_connection(other_addr);
        assert!(deliver_and_claim(&registry, addr, old_id).await.is_ok());
        assert!(
            deliver_and_claim(&registry, other_addr, old_id)
                .await
                .is_ok()
        );
        registry.register_connection(addr);
        assert!(deliver_and_claim(&registry, addr, new_id).await.is_ok());

        registry.cancel_peer_waiters(addr, old);

        for (peer, id) in [(addr, new_id), (other_addr, old_id)] {
            let duplicate = registry
                .claim_or_wait(peer, id, Duration::from_secs(1))
                .await;
            assert!(matches!(duplicate, Err(OrphanStreamError::AlreadyClaimed)));
        }
        let reused = deliver_and_claim(&registry, addr, old_id).await;
        assert!(reused.is_ok(), "{:?}", reused.err());
    }

    /// A waiter woken by its connection's drop releases its claim only when
    /// its task next runs. If the new connection has claimed the same id by
    /// then, that newer claim stays.
    #[tokio::test]
    async fn a_woken_waiter_does_not_release_a_newer_claim_of_its_key() {
        let registry = std::sync::Arc::new(OrphanStreamRegistry::new());
        let addr = dummy_addr();
        let stream_id = StreamId::next();

        let old = registry.register_connection(addr);
        let waiter = {
            let registry = registry.clone();
            tokio::spawn(async move {
                registry
                    .claim_or_wait(addr, stream_id, STREAM_CLAIM_TIMEOUT)
                    .await
            })
        };
        while registry.waiter_count() != 1 {
            tokio::task::yield_now().await;
        }

        // Nothing here yields (the runtime is single-threaded and a claim of
        // a delivered stream returns at once), so the waiter runs only after
        // the newer claim is made.
        registry.cancel_peer_waiters(addr, old);
        registry.register_connection(addr);
        let newer = deliver_and_claim(&registry, addr, stream_id).await;
        assert!(newer.is_ok(), "{:?}", newer.err());

        assert!(matches!(
            waiter.await.unwrap(),
            Err(OrphanStreamError::Disconnected)
        ));
        let duplicate = registry
            .claim_or_wait(addr, stream_id, Duration::from_secs(1))
            .await;
        assert!(matches!(duplicate, Err(OrphanStreamError::AlreadyClaimed)));
    }

    /// A mark left by an abandoned claim goes with the connection too, so it
    /// does not cancel a stream the restarted peer sends under the same id.
    #[tokio::test]
    async fn a_dropped_connections_abandoned_claim_does_not_cancel_a_reused_id() {
        let registry = OrphanStreamRegistry::new();
        let addr = dummy_addr();
        let other_addr = dummy_addr_2();
        let stream_id = StreamId::next();

        let before = registry.register_connection(addr);
        registry.abandon_claim(addr, stream_id);
        registry.abandon_claim(other_addr, stream_id);
        registry.cancel_peer_waiters(addr, before);
        registry.register_connection(addr);

        let stream = make_test_handle(stream_id);
        registry.register_test_orphan(addr, stream_id, stream.clone());
        assert!(!stream.is_cancelled());
        let other = make_test_handle(stream_id);
        registry.register_test_orphan(other_addr, stream_id, other.clone());
        assert!(other.is_cancelled(), "another peer's mark stays");
    }

    /// While another connection to the peer is up, a mark stays: the stream it
    /// is for may be on that connection.
    #[tokio::test]
    async fn an_abandoned_mark_outlives_one_of_two_connections() {
        let registry = OrphanStreamRegistry::new();
        let addr = dummy_addr();
        let stream_id = StreamId::next();

        let old = registry.register_connection(addr);
        registry.register_connection(addr);
        registry.abandon_claim(addr, stream_id);
        registry.cancel_peer_waiters(addr, old);

        let stream = make_test_handle(stream_id);
        registry.register_test_orphan(addr, stream_id, stream.clone());
        assert!(stream.is_cancelled());
    }

    /// The record of a refused stream goes with the peer's last connection, so
    /// a restarted peer's stream with the same id is waited for, not refused.
    #[tokio::test]
    async fn a_dropped_connections_refusal_does_not_fail_a_reused_id() {
        let registry = OrphanStreamRegistry::new();
        let addr = dummy_addr();
        let other_addr = dummy_addr_2();
        let stream_id = StreamId::next();

        let old = registry.register_connection(addr);
        let newer = registry.register_connection(addr);
        registry.fail_stream(addr, stream_id, OrphanStreamError::Refused);
        registry.fail_stream(other_addr, stream_id, OrphanStreamError::Refused);
        registry.cancel_peer_waiters(addr, old);
        assert_eq!(registry.failed_streams_size.load(Ordering::Relaxed), 2);
        registry.cancel_peer_waiters(addr, newer);
        assert_eq!(registry.failed_streams_size.load(Ordering::Relaxed), 1);

        registry.register_connection(addr);
        let reused = registry
            .claim_or_wait(addr, stream_id, WAITER_REGISTRATION_DELAY)
            .await;
        assert!(matches!(reused, Err(OrphanStreamError::Timeout)));
        let other = registry
            .claim_or_wait(other_addr, stream_id, WAITER_REGISTRATION_DELAY)
            .await;
        assert!(matches!(other, Err(OrphanStreamError::Refused)));
    }

    /// A claim is remembered for `ORPHAN_STREAM_TIMEOUT` and no longer, whether
    /// or not `gc_expired` has run since.
    #[tokio::test(start_paused = true)]
    async fn a_claim_expires_after_the_orphan_timeout() {
        let addr = dummy_addr();
        for run_gc in [false, true] {
            let registry = OrphanStreamRegistry::new();
            let stream_id = StreamId::next();
            assert!(deliver_and_claim(&registry, addr, stream_id).await.is_ok());

            tokio::time::advance(ORPHAN_STREAM_TIMEOUT).await;
            registry.gc_expired();
            let duplicate = registry
                .claim_or_wait(addr, stream_id, Duration::from_secs(1))
                .await;
            assert!(matches!(duplicate, Err(OrphanStreamError::AlreadyClaimed)));

            tokio::time::advance(Duration::from_millis(1)).await;
            if run_gc {
                registry.gc_expired();
                assert!(registry.claimed_streams.is_empty());
            }
            let reused = deliver_and_claim(&registry, addr, stream_id).await;
            assert!(reused.is_ok(), "run_gc={run_gc}: {:?}", reused.err());
        }
    }

    /// A busy node's recent claims survive the GC: it used to forget all of
    /// them once there were more than 1000, letting true duplicates through.
    #[tokio::test]
    async fn gc_keeps_recent_claims_on_a_busy_node() {
        let registry = OrphanStreamRegistry::new();
        let addr = dummy_addr();
        let first = StreamId::next();
        assert!(deliver_and_claim(&registry, addr, first).await.is_ok());
        for _ in 0..1000 {
            assert!(
                deliver_and_claim(&registry, addr, StreamId::next())
                    .await
                    .is_ok()
            );
        }

        registry.gc_expired();

        let duplicate = registry
            .claim_or_wait(addr, first, Duration::from_secs(1))
            .await;
        assert!(matches!(duplicate, Err(OrphanStreamError::AlreadyClaimed)));
    }

    /// Past the cap the GC forgets the oldest claims, and only those.
    #[tokio::test(start_paused = true)]
    async fn gc_forgets_the_oldest_claims_past_the_cap() {
        let registry = OrphanStreamRegistry::new();
        let addr = dummy_addr();
        let ids: Vec<_> = (0..MAX_CLAIMED_STREAMS + 2)
            .map(|_| StreamId::next())
            .collect();
        for (i, id) in ids.iter().enumerate() {
            // The two oldest are older than the rest.
            if i <= 2 {
                tokio::time::advance(Duration::from_millis(1)).await;
            }
            if i == MAX_CLAIMED_STREAMS {
                registry.gc_expired();
                assert_eq!(registry.claimed_streams.len(), i, "at the cap: all kept");
            }
            assert!(deliver_and_claim(&registry, addr, *id).await.is_ok());
        }

        registry.gc_expired();

        assert_eq!(registry.claimed_streams.len(), MAX_CLAIMED_STREAMS);
        for id in &ids[..2] {
            assert!(!registry.claimed_streams.contains_key(&(addr, *id)));
        }
    }

    /// Tombstone lifecycle: `fail_stream` does NOT refresh an existing
    /// tombstone's timestamp, `gc_expired` sweeps expired tombstones and keeps
    /// `failed_streams_size` accurate, `register_orphan` clears a stale
    /// tombstone, dead waiters get replaced by a tombstone, and retries after
    /// `Refused` succeed.
    #[tokio::test(start_paused = true)]
    async fn failed_stream_tombstone_gc_no_refresh_dead_waiter_and_retry() {
        let registry = OrphanStreamRegistry::new();
        let addr = dummy_addr();

        // 1. Tombstone is NOT refreshed by duplicate fail_stream calls and expires via gc_expired.
        let sid_expire = StreamId::next();
        registry.fail_stream(addr, sid_expire, OrphanStreamError::Refused);
        assert_eq!(registry.failed_streams_size.load(Ordering::Relaxed), 1);

        tokio::time::advance(ORPHAN_STREAM_TIMEOUT / 2).await;
        // Repeated refusal (e.g. duplicate fragment) must NOT extend TTL.
        registry.fail_stream(addr, sid_expire, OrphanStreamError::Refused);
        assert_eq!(registry.failed_streams_size.load(Ordering::Relaxed), 1);

        tokio::time::advance(ORPHAN_STREAM_TIMEOUT / 2 + Duration::from_secs(1)).await;
        registry.gc_expired();
        assert!(
            !registry.failed_streams.contains_key(&(addr, sid_expire)),
            "tombstone must expire after original ORPHAN_STREAM_TIMEOUT without being refreshed"
        );
        assert_eq!(registry.failed_streams_size.load(Ordering::Relaxed), 0);

        // 2. register_orphan clears a stale tombstone and decrements failed_streams_size.
        let sid_clear = StreamId::next();
        registry.fail_stream(addr, sid_clear, OrphanStreamError::Refused);
        assert_eq!(registry.failed_streams_size.load(Ordering::Relaxed), 1);
        registry.register_test_orphan(addr, sid_clear, make_test_handle(sid_clear));
        assert_eq!(registry.failed_streams_size.load(Ordering::Relaxed), 0);
        assert!(
            registry
                .claim_or_wait(addr, sid_clear, Duration::from_secs(1))
                .await
                .is_ok()
        );

        // 3. Dead waiter in slots is removed and replaced with a tombstone.
        let sid_dead = StreamId::next();
        let (dead_tx, dead_rx) = oneshot::channel();
        drop(dead_rx);
        registry
            .slots
            .insert((addr, sid_dead), Slot::Waiter(dead_tx, 0));
        registry.fail_stream(addr, sid_dead, OrphanStreamError::Refused);
        assert_eq!(registry.waiter_count(), 0);
        assert_eq!(registry.failed_streams_size.load(Ordering::Relaxed), 1);
        assert!(matches!(
            registry
                .claim_or_wait(addr, sid_dead, Duration::from_secs(1))
                .await,
            Err(OrphanStreamError::Refused)
        ));
        assert_eq!(registry.failed_streams_size.load(Ordering::Relaxed), 0);

        // 4. Retry on sid_dead after Refused succeeds (claimed_streams was cleared).
        registry.register_test_orphan(addr, sid_dead, make_test_handle(sid_dead));
        assert!(
            registry
                .claim_or_wait(addr, sid_dead, Duration::from_secs(1))
                .await
                .is_ok(),
            "claim_or_wait must clear claimed_streams on Refused so retries work"
        );
    }
}
