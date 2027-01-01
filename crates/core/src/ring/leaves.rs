//! Leaves: IPv6-only peers of a gateway whose ring address is IPv4 (#7074).
//!
//! Ring peers know each other by IPv4 address, and a peer's ring location is
//! derived from its address. A peer that has only IPv6 can therefore neither
//! reach most of the ring nor be placed in it. A gateway with both families
//! serves such a peer as a *leaf*: it answers the leaf's requests and sends it
//! updates, but never chooses it as a next hop, upstream or root.
//!
//! That is why leaves have a table of their own instead of an entry in
//! `connections_by_location`: code that selects a peer reads the ring's
//! connections and does not see leaves unless it asks for them.

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::RwLock;
use tokio::time::Instant;

use super::PeerKeyLocation;
use super::connection_manager::{JoinerSource, is_non_global_observed_ip};
use crate::config::GlobalRng;
use crate::transport::TransportPublicKey;

/// Leaf slots as a divisor of `max_connections`: 50 on a gateway with the
/// default 200. They come on top of the ring connections. A first guess, to be
/// revised once gateways report how many leaves they have.
const LEAF_SLOTS_DIVISOR: usize = 4;

/// The share of the leaf slots one IPv6 /48 may hold, as a divisor. One
/// subscriber can hold a whole /48, so a source needs a bound, but a mobile
/// carrier can also put many subscribers in one, so it must allow several.
const LEAF_SOURCE_DIVISOR: usize = 8;
const MIN_LEAVES_PER_SOURCE: usize = 2;

/// Whether a node known to the ring at `own` treats a peer at `peer` as a leaf:
/// `own` is a public IPv4 address and `peer` a public IPv6 one. An IPv4-mapped
/// address counts as IPv4. Private and loopback networks, and networks that are
/// IPv6 throughout, have no leaves.
pub(crate) fn is_leaf_pair(own: SocketAddr, peer: SocketAddr) -> bool {
    let (own, peer) = (own.ip().to_canonical(), peer.ip().to_canonical());
    own.is_ipv4()
        && peer.is_ipv6()
        && !is_non_global_observed_ip(&own)
        && !is_non_global_observed_ip(&peer)
}

/// How a node takes part in the network, by its ring connections (#7074).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RingLinks {
    /// It has none.
    None,
    /// All of them go to IPv6 addresses of gateways that the ring knows by an
    /// IPv4 address, so each of those gateways serves this node as a leaf.
    Leaf,
    /// It is a member of the ring.
    Ring,
}

/// The wait after a leaf's first check whether IPv4 works; it doubles after each
/// further one, up to [`IPV4_CHECK_MAX_WAIT`].
const IPV4_CHECK_FIRST_WAIT: Duration = Duration::from_secs(30);
pub(crate) const IPV4_CHECK_MAX_WAIT: Duration = Duration::from_secs(10 * 60);

/// When a leaf looks whether a gateway answers over IPv4, so that it can join
/// the ring. The first check is due at once: after an outage of both families
/// IPv6 may merely have been tried first.
#[derive(Debug, Default)]
pub(super) struct Ipv4Checks {
    /// When the next one is due, and the wait after that.
    next: Option<(Instant, Duration)>,
}

impl Ipv4Checks {
    /// Whether a check is due at `now`. If so, schedules the next.
    pub(super) fn take_due(&mut self, now: Instant) -> bool {
        let (due, wait) = self.next.unwrap_or((now, IPV4_CHECK_FIRST_WAIT));
        if now < due {
            return false;
        }
        // Spread out, since an outage makes many leaves at the same time.
        let jittered = wait.mul_f64(GlobalRng::random_range(0.8..1.2));
        self.next = Some((now + jittered, (wait * 2).min(IPV4_CHECK_MAX_WAIT)));
        true
    }

    /// The node is in the ring: start over if it ever becomes a leaf again.
    pub(super) fn stop(&mut self) {
        self.next = None;
    }
}

/// The addresses at which a gateway would serve this node as a leaf: the IPv6
/// ones of each gateway that has an IPv4 one too. `gateways` gives the
/// addresses of one gateway at a time.
pub(super) fn leaf_addresses(
    gateways: impl IntoIterator<Item = Vec<SocketAddr>>,
) -> HashSet<SocketAddr> {
    let mut found = HashSet::new();
    for addrs in gateways {
        for addr in &addrs {
            if addrs.iter().any(|ipv4| is_leaf_pair(*ipv4, *addr)) {
                found.insert(*addr);
            }
        }
    }
    found
}

/// Why a leaf was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeafRefusal {
    /// Every leaf slot is taken.
    Full,
    /// The leaf's /48 holds its share of the slots.
    SourceShare,
}

/// The leaves this node serves, by socket address. An entry lives exactly as
/// long as its connection: every path that closes one ends in
/// `ConnectionManager::prune_connection`, which removes it.
///
/// The zombie sweep exempts a leaf's connection, as it does a ring peer's. Only
/// the connection closing ends that, so an idle leaf that stays connected keeps
/// its slot.
#[derive(Debug)]
pub(super) struct LeafTable {
    // One lock, not a `DashMap`: admission checks two bounds over all entries.
    by_addr: RwLock<BTreeMap<SocketAddr, PeerKeyLocation>>,
    max: usize,
    max_per_source: usize,
    /// Requests to be served as a leaf that found no free slot.
    refused: AtomicU64,
}

impl LeafTable {
    pub(super) fn new(max_connections: usize) -> Self {
        let max = (max_connections / LEAF_SLOTS_DIVISOR).max(1);
        Self {
            by_addr: RwLock::default(),
            max,
            max_per_source: (max / LEAF_SOURCE_DIVISOR).max(MIN_LEAVES_PER_SOURCE),
            refused: AtomicU64::new(0),
        }
    }

    fn check(
        &self,
        leaves: &BTreeMap<SocketAddr, PeerKeyLocation>,
        addr: SocketAddr,
    ) -> Result<(), LeafRefusal> {
        if leaves.contains_key(&addr) {
            return Ok(());
        }
        if leaves.len() >= self.max {
            return Err(LeafRefusal::Full);
        }
        let source = JoinerSource::of(addr);
        let same_source = leaves
            .keys()
            .filter(|held| JoinerSource::of(**held) == source)
            .count();
        if same_source >= self.max_per_source {
            return Err(LeafRefusal::SourceShare);
        }
        Ok(())
    }

    /// Whether [`Self::insert`] would take a leaf at `addr` now, asked for a
    /// request to be served as one. Counts a refusal.
    pub(super) fn has_room_for(&self, addr: SocketAddr) -> Result<(), LeafRefusal> {
        let room = self.check(&self.by_addr.read(), addr);
        if room.is_err() {
            self.refused.fetch_add(1, Ordering::Relaxed);
        }
        room
    }

    pub(super) fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    pub(super) fn all(&self) -> Vec<PeerKeyLocation> {
        self.by_addr.read().values().cloned().collect()
    }

    /// Take the leaf `key` at `addr`, replacing whichever leaf was there.
    /// Returns whether it is new at that address.
    pub(super) fn insert(
        &self,
        addr: SocketAddr,
        key: TransportPublicKey,
    ) -> Result<bool, LeafRefusal> {
        let mut leaves = self.by_addr.write();
        self.check(&leaves, addr)?;
        let leaf = PeerKeyLocation::new(key, addr);
        let previous = leaves.insert(addr, leaf.clone());
        Ok(previous.as_ref() != Some(&leaf))
    }

    pub(super) fn remove(&self, addr: SocketAddr) -> Option<PeerKeyLocation> {
        self.by_addr.write().remove(&addr)
    }

    pub(super) fn get(&self, addr: SocketAddr) -> Option<PeerKeyLocation> {
        self.by_addr.read().get(&addr).cloned()
    }

    pub(super) fn get_by_key(&self, key: &TransportPublicKey) -> Option<PeerKeyLocation> {
        self.by_addr
            .read()
            .values()
            .find(|leaf| leaf.pub_key() == key)
            .cloned()
    }

    pub(super) fn len(&self) -> usize {
        self.by_addr.read().len()
    }
}

#[cfg(test)]
mod sim_e2e_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::TransportKeypair;

    fn key() -> TransportPublicKey {
        TransportKeypair::new().public().clone()
    }

    /// A public address in the `net`th /48.
    fn v6(net: u16, host: u16) -> SocketAddr {
        SocketAddr::from(([0x2001, 0xdb8, net, 0, 0, 0, 0, host], 31337))
    }

    /// Only a gateway known by a public IPv4 address serves leaves, at its
    /// public IPv6 addresses.
    #[test]
    fn leaf_addresses_are_the_ipv6_ones_of_dual_stack_gateways() {
        let gateways = [
            vec!["203.0.113.1:31337", "[2001:db8:1::1]:31337"],
            vec!["[2001:db8:2::1]:31337"],
            vec!["203.0.113.3:31337"],
            vec!["192.168.1.4:31337", "[2001:db8:4::1]:31337"],
            vec!["127.0.0.1:31337", "[::1]:31337"],
        ]
        .map(|addrs| addrs.iter().map(|a| a.parse().unwrap()).collect());
        let expected: SocketAddr = "[2001:db8:1::1]:31337".parse().unwrap();
        assert_eq!(leaf_addresses(gateways), HashSet::from([expected]));
    }

    #[test]
    fn only_public_ipv6_peers_of_a_public_ipv4_node_are_leaves() {
        let parse = |addr: &str| addr.parse::<SocketAddr>().unwrap();
        let (v4, v6) = (parse("192.0.2.1:1"), parse("[2001:db8::1]:1"));
        assert!(is_leaf_pair(v4, v6));
        assert!(is_leaf_pair(parse("[::ffff:192.0.2.1]:1"), v6));
        for (own, peer) in [
            (v4, parse("198.51.100.1:1")),
            (v4, parse("[::ffff:198.51.100.1]:1")),
            (v4, parse("[::1]:1")),
            (v4, parse("[fe80::1]:1")),
            (v4, parse("[fd00::1]:1")),
            (v6, parse("[2001:db8:1::1]:1")),
            (v6, v4),
            (parse("127.0.0.1:1"), v6),
            (parse("10.0.0.1:1"), v6),
            (parse("100.64.0.1:1"), v6),
        ] {
            assert!(!is_leaf_pair(own, peer), "{own} {peer}");
        }
    }

    #[test]
    fn leaf_slots_are_bounded_in_total_and_per_source() {
        let table = LeafTable::new(200);
        assert_eq!((table.max, table.max_per_source), (50, 6));
        for host in 0..6 {
            assert_eq!(table.insert(v6(0, host), key()), Ok(true));
        }
        assert_eq!(table.insert(v6(0, 6), key()), Err(LeafRefusal::SourceShare));
        assert_eq!(table.refused(), 0);
        assert_eq!(table.has_room_for(v6(0, 6)), Err(LeafRefusal::SourceShare));
        assert_eq!(table.refused(), 1);
        for net in 1..45 {
            assert_eq!(table.insert(v6(net, 0), key()), Ok(true));
        }
        assert_eq!(table.len(), 50);
        assert_eq!(table.insert(v6(99, 0), key()), Err(LeafRefusal::Full));
        // A leaf already held needs no slot, and one that leaves frees its own.
        assert_eq!(table.insert(v6(1, 0), key()), Ok(true));
        assert!(table.remove(v6(1, 0)).is_some());
        assert_eq!(table.insert(v6(99, 0), key()), Ok(true));
    }

    /// At once, then after 30 s, doubling to ten minutes (each within 20%), and
    /// from the start again once the node has been in the ring.
    #[test]
    fn a_leaf_checks_ipv4_at_once_and_then_ever_less_often() {
        let _rng = GlobalRng::seed_guard(0x7074);
        let mut checks = Ipv4Checks::default();
        let mut now = Instant::now();
        assert!(checks.take_due(now));
        for wait in [30, 60, 120, 240, 480, 600, 600] {
            let wait = Duration::from_secs(wait);
            assert!(!checks.take_due(now + wait.mul_f64(0.79)), "{wait:?}");
            now += wait.mul_f64(1.21);
            assert!(checks.take_due(now), "{wait:?}");
        }
        checks.stop();
        assert!(checks.take_due(now));
    }

    #[test]
    fn a_small_node_still_has_a_leaf_slot() {
        let table = LeafTable::new(0);
        assert_eq!(table.insert(v6(0, 0), key()), Ok(true));
        assert_eq!(table.insert(v6(1, 0), key()), Err(LeafRefusal::Full));
    }

    #[test]
    fn a_leaf_is_found_by_address_and_key_until_removed() {
        let table = LeafTable::new(200);
        let (a, b) = (key(), key());
        assert_eq!(table.insert(v6(0, 1), a.clone()), Ok(true));
        assert_eq!(table.insert(v6(0, 1), a.clone()), Ok(false), "unchanged");
        let leaf = PeerKeyLocation::new(a.clone(), v6(0, 1));
        assert_eq!(table.get(v6(0, 1)), Some(leaf.clone()));
        assert_eq!(table.get_by_key(&a), Some(leaf));
        // Another peer at the same address replaces it.
        assert_eq!(table.insert(v6(0, 1), b.clone()), Ok(true));
        assert_eq!(table.get_by_key(&a), None);
        assert!(table.get_by_key(&b).is_some());
        assert!(table.remove(v6(0, 1)).is_some());
        assert!(table.remove(v6(0, 1)).is_none());
        assert_eq!(table.get(v6(0, 1)), None);
    }
}
