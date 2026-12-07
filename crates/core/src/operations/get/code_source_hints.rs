//! Where a relay can get the code for a code-hash GET stream it piped (#6606).
//!
//! A relay pipes a `ResponseCodeHashStreaming` body upstream as it arrives,
//! without holding the contract's code. The upstream asks this relay for the
//! code (`FetchCode`) once the body is in. If the relay has no copy by then,
//! the `FetchCode` responder fetches it from the downstream peer the stream
//! came from, which is what this records. That peer is a holder or a relay
//! with the same hint, and by then it has finished sending the body, so the
//! code is admitted under its outbound budget as it was before #6606.
//!
//! Bounded: at most [`MAX_HINTS`] entries, each expiring [`HINT_TTL`] after it
//! was last recorded, read against the ring's `TimeSource`. At the cap the
//! entry closest to expiry is replaced, so a new pipe always gets a hint.
//!
//! At most one fetch per code hash runs on a node ([`CodeSourceHints::claim_fetch`]).
//! A second `FetchCode` for the same code waits for the running one instead
//! of starting another. Hints left by different GETs can point round a cycle
//! (A names B, B names C, C names A); without this each node on it would start
//! a fresh fetch from the next, and the chain would never end. With it the
//! first node revisited waits, and the cycle unwinds when that wait ends.

use std::net::SocketAddr;
use std::time::Duration;

use std::sync::Arc;

use dashmap::DashMap;
use freenet_stdlib::prelude::CodeHash;
use tokio::sync::Notify;
use tokio::time::Instant;

/// Most hints held at once. One per code hash piped in the last
/// [`HINT_TTL`]; a busy relay pipes far fewer distinct contracts than this.
pub(crate) const MAX_HINTS: usize = 1024;

/// How long a hint lives after it was last recorded. The pipe records it when
/// the header goes upstream and again when this relay's copy of the body has
/// arrived, so this covers the upstream's `FetchCode`, which follows the body.
/// A body still arriving after this long (50 MB at under about 80 KB/s) is
/// left without a hint until it completes, when it is recorded again.
pub(crate) const HINT_TTL: Duration = Duration::from_secs(10 * 60);

/// See the module doc.
pub(crate) struct CodeSourceHints {
    hints: DashMap<CodeHash, (SocketAddr, Instant)>,
    /// Code hashes this node is fetching from a hint's source right now. An
    /// entry lives only as long as its [`FetchLeader`], so the map holds at
    /// most one entry per running `FetchCode` responder, which admission
    /// already bounds.
    in_flight: Arc<DashMap<CodeHash, Arc<Notify>>>,
}

/// Whether the caller fetches the code itself or waits for a fetch already
/// running on this node.
pub(crate) enum FetchSlot {
    /// No fetch for this code hash was running; the caller does it. Dropping
    /// the leader ends the slot and wakes every follower.
    Leader(FetchLeader),
    /// A fetch is running; wait on this, then look in the local cache.
    Follower(Arc<Notify>),
}

/// See [`FetchSlot::Leader`].
pub(crate) struct FetchLeader {
    in_flight: Arc<DashMap<CodeHash, Arc<Notify>>>,
    code_hash: CodeHash,
    notify: Arc<Notify>,
}

impl Drop for FetchLeader {
    fn drop(&mut self) {
        self.in_flight.remove(&self.code_hash);
        self.notify.notify_waiters();
    }
}

impl Default for CodeSourceHints {
    fn default() -> Self {
        Self {
            hints: crate::util::compact_dashmap(),
            in_flight: Arc::new(crate::util::compact_dashmap()),
        }
    }
}

impl CodeSourceHints {
    /// Record that `source` sent a code-hash stream for `code_hash` at `now`.
    pub(crate) fn record(&self, code_hash: CodeHash, source: SocketAddr, now: Instant) {
        let expires = now + HINT_TTL;
        if !self.hints.contains_key(&code_hash) && self.hints.len() >= MAX_HINTS {
            self.hints.retain(|_, (_, at)| *at > now);
            if self.hints.len() >= MAX_HINTS {
                // Collect first: removing while iterating would deadlock on
                // the shard guard.
                let soonest = self
                    .hints
                    .iter()
                    .min_by_key(|entry| entry.value().1)
                    .map(|entry| *entry.key());
                if let Some(victim) = soonest {
                    self.hints.remove(&victim);
                }
            }
        }
        self.hints.insert(code_hash, (source, expires));
    }

    /// The peer to fetch `code_hash` from, unless its hint has expired.
    pub(crate) fn source_for(&self, code_hash: &CodeHash, now: Instant) -> Option<SocketAddr> {
        let (source, expires) = *self.hints.get(code_hash)?;
        if expires > now {
            Some(source)
        } else {
            self.hints.remove_if(code_hash, |_, (_, at)| *at <= now);
            None
        }
    }

    /// Take the fetch slot for `code_hash`, or join the fetch that holds it.
    pub(crate) fn claim_fetch(&self, code_hash: CodeHash) -> FetchSlot {
        match self.in_flight.entry(code_hash) {
            dashmap::mapref::entry::Entry::Occupied(running) => {
                FetchSlot::Follower(running.get().clone())
            }
            dashmap::mapref::entry::Entry::Vacant(slot) => {
                let notify = Arc::new(Notify::new());
                slot.insert(notify.clone());
                FetchSlot::Leader(FetchLeader {
                    in_flight: self.in_flight.clone(),
                    code_hash,
                    notify,
                })
            }
        }
    }

    /// Whether a fetch for `code_hash` is running.
    pub(crate) fn fetch_running(&self, code_hash: &CodeHash) -> bool {
        self.in_flight.contains_key(code_hash)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.hints.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(n: u16) -> CodeHash {
        let mut bytes = [0u8; 32];
        bytes[..2].copy_from_slice(&n.to_le_bytes());
        CodeHash::new(bytes)
    }

    fn addr(n: u16) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, 1], n))
    }

    #[test]
    fn a_hint_names_its_source_until_it_expires() {
        let hints = CodeSourceHints::default();
        let t0 = Instant::now();
        hints.record(hash(1), addr(1), t0);
        assert_eq!(hints.source_for(&hash(1), t0), Some(addr(1)));
        assert_eq!(hints.source_for(&hash(2), t0), None);
        let late = t0 + HINT_TTL;
        assert_eq!(hints.source_for(&hash(1), late), None);
        assert_eq!(hints.len(), 0, "an expired hint is dropped when read");
    }

    #[test]
    fn recording_again_extends_the_hint_and_takes_the_latest_source() {
        let hints = CodeSourceHints::default();
        let t0 = Instant::now();
        hints.record(hash(1), addr(1), t0);
        let t1 = t0 + HINT_TTL / 2;
        hints.record(hash(1), addr(2), t1);
        assert_eq!(hints.source_for(&hash(1), t0 + HINT_TTL), Some(addr(2)));
    }

    #[test]
    fn the_map_never_exceeds_its_cap_and_a_new_hint_is_always_kept() {
        let hints = CodeSourceHints::default();
        let t0 = Instant::now();
        for n in 0..MAX_HINTS as u16 {
            hints.record(hash(n), addr(n), t0 + Duration::from_millis(u64::from(n)));
        }
        assert_eq!(hints.len(), MAX_HINTS);
        let now = t0 + Duration::from_secs(1);
        hints.record(hash(u16::MAX), addr(9), now);
        assert_eq!(hints.len(), MAX_HINTS);
        assert_eq!(hints.source_for(&hash(u16::MAX), now), Some(addr(9)));
        assert_eq!(
            hints.source_for(&hash(0), now),
            None,
            "the hint closest to expiry made room"
        );
        assert_eq!(hints.source_for(&hash(1), now), Some(addr(1)));
    }

    #[tokio::test]
    async fn one_fetch_per_code_hash_and_its_end_wakes_followers() {
        let hints = CodeSourceHints::default();
        let FetchSlot::Leader(leader) = hints.claim_fetch(hash(1)) else {
            panic!("the first claim leads");
        };
        assert!(hints.fetch_running(&hash(1)));
        let FetchSlot::Follower(notify) = hints.claim_fetch(hash(1)) else {
            panic!("a second claim for the same code follows");
        };
        assert!(
            matches!(hints.claim_fetch(hash(2)), FetchSlot::Leader(_)),
            "other code is independent"
        );
        let woken = notify.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        drop(leader);
        tokio::time::timeout(Duration::from_secs(1), woken)
            .await
            .expect("ending the fetch wakes its followers");
        assert!(!hints.fetch_running(&hash(1)));
        assert!(matches!(hints.claim_fetch(hash(1)), FetchSlot::Leader(_)));
    }

    #[test]
    fn expired_hints_make_room_before_any_live_one_is_replaced() {
        let hints = CodeSourceHints::default();
        let t0 = Instant::now();
        for n in 0..MAX_HINTS as u16 {
            hints.record(hash(n), addr(n), t0);
        }
        let later = t0 + HINT_TTL + Duration::from_secs(1);
        hints.record(hash(u16::MAX), addr(9), later);
        assert_eq!(hints.len(), 1, "every expired hint was swept");
    }
}
