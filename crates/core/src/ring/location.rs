use anyhow::bail;
use freenet_stdlib::prelude::{ContractInstanceId, ContractKey};
use std::fmt::Display;
use std::hash::Hasher;
use std::ops::Add;

use crate::config::GlobalRng;

/// An abstract location on the 1D ring, represented by a real number on the interal [0, 1]
#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, Copy)]
#[serde(try_from = "f64")]
pub struct Location(pub(crate) f64);

#[cfg(test)]
impl<'a> arbitrary::Arbitrary<'a> for Location {
    fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
        let raw = u.arbitrary::<u64>()?;
        Ok(Location(raw as f64 / u64::MAX as f64))
    }
}

impl Location {
    pub fn from_address(addr: &std::net::SocketAddr) -> Self {
        Self::deterministic_loc(addr)
    }

    fn deterministic_loc(addr: &std::net::SocketAddr) -> Self {
        // An IPv4-mapped IPv6 address (`::ffff:a.b.c.d`, what a dual-stack
        // socket reports for an IPv4 peer) is the IPv4 peer: derive its
        // location from the IPv4 address. Its first three segments are zero,
        // so the IPv6 arm would otherwise mix in the PORT, letting one host
        // take a fresh location per port and defeating the /24 mask.
        let ip = match addr.ip() {
            std::net::IpAddr::V6(ipv6) => ipv6
                .to_ipv4_mapped()
                .map(std::net::IpAddr::V4)
                .unwrap_or(std::net::IpAddr::V6(ipv6)),
            ip @ std::net::IpAddr::V4(_) => ip,
        };
        match ip {
            std::net::IpAddr::V4(ipv4) => {
                let value: u32 = ipv4.into();
                // Mask out the last byte for sybil mitigation
                let masked_value = value & 0xFFFFFF00;
                // For localhost (127.x.x.x), include port to differentiate simulation peers
                let hash_input = if ipv4.is_loopback() {
                    (masked_value as u64) | ((addr.port() as u64) << 32)
                } else {
                    masked_value as u64
                };
                let hashed = distribute_hash(hash_input);
                Location(hashed as f64 / u64::MAX as f64)
            }
            std::net::IpAddr::V6(ipv6) => {
                let segments = ipv6.segments();
                // We only use the first 3 segments for sybil mitigation
                let combined_segments = (u64::from(segments[0]) << 32)
                    | (u64::from(segments[1]) << 16)
                    | u64::from(segments[2]);
                // For localhost/link-local (::1 or fe80::), include port to differentiate
                // simulation peers. These addresses have first 3 segments as 0 or similar.
                let hash_input = if ipv6.is_loopback() || combined_segments == 0 {
                    combined_segments | ((addr.port() as u64) << 48)
                } else {
                    combined_segments
                };
                let hashed = distribute_hash(hash_input);
                Location(hashed as f64 / u64::MAX as f64)
            }
        }
    }

    pub fn new(location: f64) -> Self {
        debug_assert!(
            (0.0..=1.0).contains(&location),
            "Location must be in the range [0, 1]"
        );
        Location(location)
    }

    /// Returns a new location rounded to ensure it is between 0.0 and 1.0
    pub fn new_rounded(location: f64) -> Self {
        Self::new(location.rem_euclid(1.0))
    }

    /// Returns a new random location.
    pub fn random() -> Self {
        Location(GlobalRng::random_range(0.0..=1.0))
    }

    /// Compute the distance between two locations.
    pub fn distance(&self, other: impl std::borrow::Borrow<Location>) -> Distance {
        let d = (self.0 - other.borrow().0).abs();
        if d < 0.5f64 {
            Distance::new(d)
        } else {
            Distance::new(1.0f64 - d)
        }
    }

    /// Signed shortest-arc distance from `self` to `other` on the ring.
    ///
    /// Positive = clockwise (increasing location mod 1).
    /// Negative = counterclockwise.
    /// Range: (-0.5, 0.5]. Distance exactly 0.5 returns +0.5 (arbitrary convention).
    pub fn signed_distance(&self, other: impl std::borrow::Borrow<Location>) -> f64 {
        let diff = other.borrow().0 - self.0;
        if diff > 0.5 {
            diff - 1.0
        } else if diff < -0.5 {
            diff + 1.0
        } else if diff == -0.5 {
            0.5 // antipode convention: always positive
        } else {
            diff
        }
    }

    pub fn as_f64(&self) -> f64 {
        self.0
    }

    pub(crate) fn from_contract_key(bytes: &[u8]) -> Self {
        let mut value = 0.0;
        let mut divisor = 256.0;
        for byte in bytes {
            value += *byte as f64 / divisor;
            divisor *= 256.0;
        }
        Location::try_from(value).expect("value should be between 0 and 1")
    }
}

impl std::ops::Add<Distance> for Location {
    type Output = (Location, Location);

    /// Returns the positive and directive locations on the ring  at the given distance.
    fn add(self, distance: Distance) -> Self::Output {
        let neg_loc = self.0 - distance.0;
        let pos_loc = self.0 + distance.0;
        (Location(neg_loc), Location(pos_loc))
    }
}

/// Ensure at compile time locations can only be constructed from well formed contract keys
/// (which have been hashed with a strong, cryptographically safe, hash function first).
impl From<&ContractKey> for Location {
    fn from(key: &ContractKey) -> Self {
        Self::from_contract_key(key.id().as_bytes())
    }
}

impl From<&ContractInstanceId> for Location {
    fn from(key: &ContractInstanceId) -> Self {
        Self::from_contract_key(key.as_bytes())
    }
}

impl Display for Location {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Approximate equality using `f64::EPSILON` tolerance for legacy callers and
/// arithmetic comparisons.
///
/// Note on `Eq`/`Ord`/`Hash` consistency: `Ord` and `Hash` use canonical exact
/// IEEE-754 bits (with `-0.0` normalized to `+0.0`), so `BTreeMap`/`BTreeSet`
/// (`Ord`) is completely self-consistent and `a.cmp(&b) == Ordering::Equal`
/// implies both `a == b` and equal hashes. However, values differing by less
/// than `f64::EPSILON` compare equal under `PartialEq` while hashing
/// differently, so `HashMap`/`HashSet` lookups require bit-identical keys.
impl PartialEq for Location {
    fn eq(&self, other: &Self) -> bool {
        (self.0 - other.0).abs() < f64::EPSILON
    }
}

/// Valid locations are finite values in `[0.0, 1.0]`. `Ord` uses `f64::total_cmp`
/// with `-0.0` canonicalized to `+0.0` so comparisons cannot panic even if a
/// non-finite value were constructed bypassing `TryFrom`/`Deserialize`.
impl Eq for Location {}

impl Ord for Location {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let a = if self.0 == 0.0 { 0.0 } else { self.0 };
        let b = if other.0 == 0.0 { 0.0 } else { other.0 };
        a.total_cmp(&b)
    }
}

impl PartialOrd for Location {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl std::hash::Hash for Location {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let v = if self.0 == 0.0 { 0.0 } else { self.0 };
        state.write_u64(v.to_bits());
    }
}

impl TryFrom<f64> for Location {
    type Error = anyhow::Error;

    fn try_from(value: f64) -> Result<Self, Self::Error> {
        if !value.is_finite() || !(0.0..=1.0).contains(&value) {
            bail!(
                "expected a finite value between 0.0 and 1.0, received {}",
                value
            )
        } else {
            let canonical = if value == 0.0 { 0.0 } else { value };
            Ok(Location(canonical))
        }
    }
}

#[derive(Debug, Copy, Clone)]
pub struct Distance(f64);

impl Distance {
    pub fn new(value: f64) -> Self {
        debug_assert!(!value.is_nan(), "Distance cannot be NaN");
        debug_assert!(
            (0.0..=1.0).contains(&value),
            "Distance must be in the range [0, 1.0]"
        );
        if value <= 0.5 {
            Distance(value)
        } else {
            Distance(1.0 - value)
        }
    }

    pub fn as_f64(&self) -> f64 {
        self.0
    }
}

impl Add for Distance {
    type Output = Self;

    fn add(self, rhs: Self) -> Self::Output {
        let d = self.0 + rhs.0;
        if d > 0.5 {
            Distance::new(1.0 - d)
        } else {
            Distance::new(d)
        }
    }
}

impl PartialEq for Distance {
    fn eq(&self, other: &Self) -> bool {
        (self.0 - other.0).abs() < f64::EPSILON
    }
}

impl PartialOrd for Distance {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Eq for Distance {}

impl Ord for Distance {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let a = if self.0 == 0.0 { 0.0 } else { self.0 };
        let b = if other.0 == 0.0 { 0.0 } else { other.0 };
        a.total_cmp(&b)
    }
}

impl Display for Distance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A simple, non-cryptographic hash function for evenly distributing integer inputs.
///
/// # Purpose
/// This function generates a hash that evenly distributes input values, even if they
/// are sequential or exhibit patterns. It is **not cryptographically secure** but is
/// suitable for use cases such as hash tables, randomized ordering, or lookup keys.
///
/// # Supported Types
/// Works with any unsigned integer type (`u8`, `u16`, `u32`, `u64`, `u128`) and returns
/// a value of the **same type** as the input.
///
/// # Implementation
/// - Uses a series of bit-mixing operations (multiplication by large primes and XOR shifts).
/// - Inspired by techniques from MurmurHash and SplitMix64, optimized for speed and distribution.
fn distribute_hash(x: u64) -> u64 {
    let mut h = x;
    h = h.wrapping_mul(0x517cc1b727220a95);
    h ^= h >> 32;
    h = h.wrapping_mul(0x4cf5ad432745937f);
    h ^= h >> 28;
    h = h.wrapping_mul(0x2f38a814cad5c4ed);
    h ^= h >> 31;
    h
}

#[cfg(test)]
mod test {
    use rstest::rstest;
    use std::hash::Hash;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

    use super::*;

    // ============ Location construction tests ============

    #[rstest]
    #[case::middle(0.5, 0.5)]
    #[case::zero(0.0, 0.0)]
    #[case::one(1.0, 1.0)]
    #[case::quarter(0.25, 0.25)]
    fn test_location_new(#[case] input: f64, #[case] expected: f64) {
        let loc = Location::new(input);
        assert_eq!(loc.as_f64(), expected);
    }

    #[rstest]
    #[case::within_range(0.75, 0.75)]
    #[case::wraps_above_one(1.25, 0.25)]
    #[case::wraps_far_above(2.5, 0.5)]
    #[case::negative_wraps(- 0.25, 0.75)]
    #[case::negative_far_wraps(- 1.25, 0.75)]
    fn test_location_new_rounded(#[case] input: f64, #[case] expected: f64) {
        let loc = Location::new_rounded(input);
        assert!((loc.as_f64() - expected).abs() < f64::EPSILON);
    }

    #[rstest]
    #[case::valid_middle(0.5, true, Some(0.5))]
    #[case::valid_zero(0.0, true, Some(0.0))]
    #[case::valid_one(1.0, true, Some(1.0))]
    #[case::invalid_above(1.5, false, None)]
    #[case::invalid_below(- 0.1, false, None)]
    fn test_location_try_from(
        #[case] input: f64,
        #[case] should_succeed: bool,
        #[case] expected: Option<f64>,
    ) {
        let loc: Result<Location, _> = input.try_into();
        assert_eq!(loc.is_ok(), should_succeed);
        if let Some(exp) = expected {
            assert_eq!(loc.unwrap().as_f64(), exp);
        }
    }

    #[test]
    fn test_location_random_in_range() {
        // Generate multiple random locations and verify they're in range
        for _ in 0..100 {
            let loc = Location::random();
            assert!(loc.as_f64() >= 0.0 && loc.as_f64() <= 1.0);
        }
    }

    // ============ Location distance tests ============

    #[rstest]
    #[case::same_location(0.5, 0.5, 0.0)]
    #[case::adjacent(0.0, 0.25, 0.25)]
    #[case::wrap_around(0.0, 0.9, 0.1)]
    #[case::exactly_half(0.0, 0.5, 0.5)]
    #[case::middle_range(0.75, 0.50, 0.25)]
    fn test_location_distance(#[case] loc1: f64, #[case] loc2: f64, #[case] expected_dist: f64) {
        let l0 = Location::new(loc1);
        let l1 = Location::new(loc2);
        assert_eq!(l0.distance(l1), Distance::new(expected_dist));
    }

    #[rstest]
    #[case::forward(0.3, 0.7)]
    #[case::backward(0.7, 0.3)]
    #[case::near_boundary(0.1, 0.9)]
    fn test_location_distance_symmetry(#[case] loc1: f64, #[case] loc2: f64) {
        let l0 = Location::new(loc1);
        let l1 = Location::new(loc2);
        assert_eq!(l0.distance(l1), l1.distance(l0));
    }

    // ============ Location arithmetic tests ============

    #[rstest]
    #[case::middle(0.5, 0.1, 0.4, 0.6)]
    #[case::near_boundary(0.05, 0.1, - 0.05, 0.15)]
    #[case::at_zero(0.0, 0.2, - 0.2, 0.2)]
    fn test_location_add_distance(
        #[case] loc: f64,
        #[case] dist: f64,
        #[case] expected_neg: f64,
        #[case] expected_pos: f64,
    ) {
        let location = Location::new(loc);
        let distance = Distance::new(dist);
        let (neg, pos) = location + distance;

        assert!((neg.as_f64() - expected_neg).abs() < f64::EPSILON);
        assert!((pos.as_f64() - expected_pos).abs() < f64::EPSILON);
    }

    // ============ Location equality and ordering tests ============

    #[rstest]
    #[case::same_value(0.5, 0.5, true)]
    #[case::different_values(0.3, 0.7, false)]
    fn test_location_equality(#[case] val1: f64, #[case] val2: f64, #[case] expected_equal: bool) {
        let l1 = Location::new(val1);
        let l2 = Location::new(val2);
        assert_eq!(l1 == l2, expected_equal);
    }

    #[test]
    fn test_location_equality_with_epsilon() {
        // Locations should be equal if difference is less than f64::EPSILON
        let l1 = Location::new(0.5);
        let l2 = Location(0.5 + f64::EPSILON / 2.0);
        assert_eq!(l1, l2);
    }

    #[rstest]
    #[case::ascending(0.3, 0.7)]
    #[case::near_zero(0.0, 0.1)]
    #[case::near_one(0.8, 0.9)]
    fn test_location_ordering(#[case] smaller: f64, #[case] larger: f64) {
        let l1 = Location::new(smaller);
        let l2 = Location::new(larger);
        assert!(l1 < l2);
        assert!(l2 > l1);
    }

    #[test]
    fn test_location_sorting() {
        let mut locs = [
            Location::new(0.7),
            Location::new(0.2),
            Location::new(0.9),
            Location::new(0.1),
        ];
        locs.sort();

        assert_eq!(locs[0].as_f64(), 0.1);
        assert_eq!(locs[1].as_f64(), 0.2);
        assert_eq!(locs[2].as_f64(), 0.7);
        assert_eq!(locs[3].as_f64(), 0.9);
    }

    // ============ Location hashing tests ============

    #[test]
    fn test_location_hash_consistency() {
        use std::collections::hash_map::DefaultHasher;

        let loc1 = Location::new(0.5);
        let loc2 = Location::new(0.5);

        let mut hasher1 = DefaultHasher::new();
        let mut hasher2 = DefaultHasher::new();

        loc1.hash(&mut hasher1);
        loc2.hash(&mut hasher2);

        assert_eq!(hasher1.finish(), hasher2.finish());
    }

    #[test]
    fn test_location_in_hashset() {
        use std::collections::HashSet;

        let mut set = HashSet::new();
        set.insert(Location::new(0.1));
        set.insert(Location::new(0.2));
        set.insert(Location::new(0.1)); // duplicate

        assert_eq!(set.len(), 2);
    }

    // ============ Location display tests ============

    #[test]
    fn test_location_display() {
        let loc = Location::new(0.5);
        assert_eq!(format!("{}", loc), "0.5");
    }

    // ============ Distance tests ============

    #[rstest]
    #[case::valid_small(0.3, 0.3)]
    #[case::exactly_half(0.5, 0.5)]
    #[case::normalizes_above_half(0.7, 0.3)]
    #[case::zero(0.0, 0.0)]
    fn test_distance_new(#[case] input: f64, #[case] expected: f64) {
        let d = Distance::new(input);
        assert!((d.as_f64() - expected).abs() < 1e-10);
    }

    #[rstest]
    #[case::simple_sum(0.1, 0.2, 0.3)]
    #[case::wraps_above_half(0.3, 0.4, 0.3)]
    #[case::at_boundary(0.25, 0.25, 0.5)]
    fn test_distance_add(#[case] d1: f64, #[case] d2: f64, #[case] expected: f64) {
        let dist1 = Distance::new(d1);
        let dist2 = Distance::new(d2);
        let sum = dist1 + dist2;
        assert!((sum.as_f64() - expected).abs() < 1e-10);
    }

    #[rstest]
    #[case::same_value(0.25, 0.25, true)]
    #[case::different_values(0.1, 0.3, false)]
    fn test_distance_equality(#[case] val1: f64, #[case] val2: f64, #[case] expected_equal: bool) {
        let d1 = Distance::new(val1);
        let d2 = Distance::new(val2);
        assert_eq!(d1 == d2, expected_equal);
    }

    #[rstest]
    #[case::ascending(0.1, 0.3)]
    #[case::near_zero(0.0, 0.1)]
    fn test_distance_ordering(#[case] smaller: f64, #[case] larger: f64) {
        let d1 = Distance::new(smaller);
        let d2 = Distance::new(larger);
        assert!(d1 < d2);
    }

    #[test]
    fn test_distance_display() {
        let d = Distance::new(0.25);
        assert_eq!(format!("{}", d), "0.25");
    }

    // ============ Contract key location tests ============

    #[test]
    fn test_location_from_contract_key() {
        // Test that contract key bytes produce valid locations
        let bytes = [0x12, 0x34, 0x56, 0x78];
        let loc = Location::from_contract_key(&bytes);
        assert!(loc.as_f64() >= 0.0 && loc.as_f64() <= 1.0);
    }

    #[test]
    fn test_location_from_contract_key_consistency() {
        let bytes = [0xAB, 0xCD, 0xEF, 0x01];
        let loc1 = Location::from_contract_key(&bytes);
        let loc2 = Location::from_contract_key(&bytes);
        assert_eq!(loc1, loc2);
    }

    #[test]
    fn test_location_from_contract_key_different_bytes() {
        let bytes1 = [0x00, 0x00, 0x00, 0x01];
        let bytes2 = [0x00, 0x00, 0x00, 0x02];
        let loc1 = Location::from_contract_key(&bytes1);
        let loc2 = Location::from_contract_key(&bytes2);
        assert_ne!(loc1, loc2);
    }

    // ============ IPv4 address tests ============

    #[test]
    fn test_ipv4_address_location_distribution() {
        use rand::prelude::*;
        use rand::rngs::StdRng;

        // Use seeded RNG for reproducible tests
        let mut rng = StdRng::seed_from_u64(12345);

        // Generate 100 random IP addresses wih seeded RNG
        let ips = (0..100)
            .map(|_| {
                let ip = Ipv4Addr::new(rng.random(), rng.random(), rng.random(), rng.random());
                SocketAddr::new(IpAddr::V4(ip), 12345)
            })
            .collect::<Vec<_>>();

        // Compute locations for each IP address
        let locations: Vec<f64> = ips
            .into_iter()
            .map(|addr| Location::deterministic_loc(&addr).0)
            .collect();

        // Verify all locations are between 0 and 1
        for loc in &locations {
            assert!(*loc >= 0.0 && *loc <= 1.0);
        }

        // Sort locations to check distribution
        let mut sorted_locs = locations.clone();
        sorted_locs.sort_by(|a, b| a.partial_cmp(b).unwrap());

        // Check that locations are reasonably distributed
        // by ensuring the gaps between consecutive locations
        // aren't too large (shouldn't have huge empty spaces)
        let max_acceptable_gap = 0.2; // 20% of the ring
        for i in 1..sorted_locs.len() {
            let gap = sorted_locs[i] - sorted_locs[i - 1];
            assert!(
                gap < max_acceptable_gap,
                "Found too large gap ({gap}) between consecutive locations"
            );
        }

        // Also check wrap-around gap
        let wrap_gap = 1.0 - sorted_locs.last().unwrap() + sorted_locs[0];
        assert!(
            wrap_gap < max_acceptable_gap,
            "Found too large wrap-around gap ({wrap_gap})"
        );
    }

    #[test]
    fn test_ipv4_address_location() {
        let addresses = [
            SocketAddr::new(IpAddr::V4([86, 38, 75, 158].into()), 12345),
            SocketAddr::new(IpAddr::V4([103, 169, 0, 130].into()), 12345),
            SocketAddr::new(IpAddr::V4([20, 5, 226, 4].into()), 12345),
        ];

        let locations: Vec<Location> = addresses.iter().map(Location::deterministic_loc).collect();
        let expected_locations = vec![
            Location(0.7110288569038304),
            Location(0.6202899973091933),
            Location(0.2587135150434003),
        ];
        assert_eq!(locations, expected_locations);
    }

    #[test]
    fn test_ipv4_last_byte_masked() {
        // Two IPs that differ only in last byte should have same location
        // (sybil mitigation)
        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)), 12345);
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 255)), 12345);

        let loc1 = Location::from_address(&addr1);
        let loc2 = Location::from_address(&addr2);

        assert_eq!(loc1, loc2);
    }

    #[test]
    fn test_ipv4_different_subnets() {
        // IPs in different /24 subnets should have different locations
        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)), 12345);
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 2, 1)), 12345);

        let loc1 = Location::from_address(&addr1);
        let loc2 = Location::from_address(&addr2);

        assert_ne!(loc1, loc2);
    }

    // ============ IPv6 address tests ============

    #[test]
    fn test_ipv6_address_location() {
        let addresses = [
            SocketAddr::new(
                IpAddr::V6(
                    [
                        0x2001, 0xdb8, 0x1234, 0x5678, 0xabcd, 0xef01, 0x2345, 0x6789,
                    ]
                    .into(),
                ),
                12345,
            ),
            SocketAddr::new(
                IpAddr::V6(
                    [
                        0xfe80, 0x0000, 0x0000, 0x0000, 0x0202, 0xb3ff, 0xfe1e, 0x8329,
                    ]
                    .into(),
                ),
                12345,
            ),
            SocketAddr::new(
                IpAddr::V6(
                    [
                        0x2001, 0x4860, 0x4860, 0x0000, 0x0000, 0x0000, 0x0000, 0x8888,
                    ]
                    .into(),
                ),
                12345,
            ),
        ];

        let locations: Vec<Location> = addresses.iter().map(Location::deterministic_loc).collect();
        let expected_locations = vec![
            Location(0.4539831101283351),
            Location(0.7201264112803492),
            Location(0.2243401485619054),
        ];
        assert_eq!(locations, expected_locations);
    }

    #[test]
    fn test_ipv6_uses_first_three_segments() {
        // Two IPv6 addresses with same first 3 segments should have same location
        let addr1 = SocketAddr::new(
            IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0x1234, 0x0001, 0, 0, 0, 1)),
            12345,
        );
        let addr2 = SocketAddr::new(
            IpAddr::V6(Ipv6Addr::new(
                0x2001, 0xdb8, 0x1234, 0x9999, 0xFFFF, 0xFFFF, 0xFFFF, 0xFFFF,
            )),
            12345,
        );

        let loc1 = Location::from_address(&addr1);
        let loc2 = Location::from_address(&addr2);

        assert_eq!(loc1, loc2);
    }

    #[test]
    fn test_ipv6_different_prefix() {
        // IPv6 addresses with different first 3 segments should have different locations
        let addr1 = SocketAddr::new(
            IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0x1234, 0, 0, 0, 0, 1)),
            12345,
        );
        let addr2 = SocketAddr::new(
            IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0x5678, 0, 0, 0, 0, 1)),
            12345,
        );

        let loc1 = Location::from_address(&addr1);
        let loc2 = Location::from_address(&addr2);

        assert_ne!(loc1, loc2);
    }

    #[test]
    fn test_ipv6_localhost_different_ports() {
        // IPv6 localhost (::1) addresses with different ports should have different locations.
        // This is essential for simulation tests where multiple peers run on localhost
        // with different ports. Without this, all peers would get location 0 because
        // the first 3 segments of ::1 are all zeros.
        let addr1 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 54710);
        let addr2 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 59678);
        let addr3 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 52112);

        let loc1 = Location::from_address(&addr1);
        let loc2 = Location::from_address(&addr2);
        let loc3 = Location::from_address(&addr3);

        // All three should be different
        assert_ne!(
            loc1, loc2,
            "Localhost ports 54710 and 59678 should have different locations"
        );
        assert_ne!(
            loc1, loc3,
            "Localhost ports 54710 and 52112 should have different locations"
        );
        assert_ne!(
            loc2, loc3,
            "Localhost ports 59678 and 52112 should have different locations"
        );

        // All should be valid locations (between 0 and 1)
        assert!(loc1.as_f64() > 0.0 && loc1.as_f64() < 1.0);
        assert!(loc2.as_f64() > 0.0 && loc2.as_f64() < 1.0);
        assert!(loc3.as_f64() > 0.0 && loc3.as_f64() < 1.0);
    }

    #[test]
    fn test_ipv4_localhost_different_ports() {
        // IPv4 localhost (127.0.0.1) addresses with different ports should also have
        // different locations for simulation tests.
        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 54710);
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 59678);

        let loc1 = Location::from_address(&addr1);
        let loc2 = Location::from_address(&addr2);

        assert_ne!(
            loc1, loc2,
            "IPv4 localhost ports should have different locations"
        );
    }

    // ============ Original tests ============

    #[test]
    fn location_dist() {
        let l0 = Location(0.);
        let l1 = Location(0.25);
        assert!(l0.distance(l1) == Distance(0.25));

        let l0 = Location(0.75);
        let l1 = Location(0.50);
        assert!(l0.distance(l1) == Distance(0.25));
    }

    // ============ Signed distance tests ============

    #[rstest]
    #[case::same_location(0.5, 0.5, 0.0)]
    #[case::cw_adjacent(0.0, 0.25, 0.25)]
    #[case::ccw_adjacent(0.25, 0.0, -0.25)]
    #[case::cw_wrap(0.9, 0.1, 0.2)]
    #[case::ccw_wrap(0.1, 0.9, -0.2)]
    #[case::antipode(0.0, 0.5, 0.5)]
    #[case::antipode_reverse(0.5, 0.0, 0.5)]
    #[case::antipode_convention(0.25, 0.75, 0.5)]
    fn test_signed_distance(#[case] from: f64, #[case] to: f64, #[case] expected: f64) {
        let l0 = Location::new(from);
        let l1 = Location::new(to);
        let sd = l0.signed_distance(l1);
        assert!(
            (sd - expected).abs() < f64::EPSILON,
            "signed_distance({from}, {to}) = {sd}, expected {expected}"
        );
    }

    #[rstest]
    #[case::quarter(0.3, 0.55)]
    #[case::near_boundary(0.05, 0.95)]
    #[case::wrap(0.8, 0.2)]
    fn test_signed_distance_antisymmetry(#[case] a: f64, #[case] b: f64) {
        let la = Location::new(a);
        let lb = Location::new(b);
        let sd_ab = la.signed_distance(lb);
        let sd_ba = lb.signed_distance(la);
        assert!(
            (sd_ab + sd_ba).abs() < f64::EPSILON,
            "signed_distance({a},{b})={sd_ab} + signed_distance({b},{a})={sd_ba} should be 0"
        );
    }

    #[test]
    fn test_signed_distance_abs_equals_distance() {
        // |signed_distance| should always equal distance()
        let pairs = [(0.0, 0.25), (0.9, 0.1), (0.3, 0.8), (0.0, 0.5), (0.5, 0.0)];
        for (a, b) in pairs {
            let la = Location::new(a);
            let lb = Location::new(b);
            let sd = la.signed_distance(lb).abs();
            let d = la.distance(lb).as_f64();
            assert!(
                (sd - d).abs() < f64::EPSILON,
                "|signed_distance({a},{b})|={sd} != distance({a},{b})={d}"
            );
        }
    }

    /// A dual-stack socket's view of an IPv4 peer gets that peer's IPv4
    /// location, independent of port, like the plain IPv4 address does.
    #[test]
    fn ipv4_mapped_addresses_get_the_ipv4_location() {
        let v4: SocketAddr = "203.0.113.7:5000".parse().unwrap();
        let mapped: SocketAddr = "[::ffff:203.0.113.7]:5000".parse().unwrap();
        let mapped_other_port: SocketAddr = "[::ffff:203.0.113.9]:6000".parse().unwrap();
        let loc = Location::from_address(&v4).as_f64();
        assert_eq!(Location::from_address(&mapped).as_f64(), loc);
        assert_eq!(
            Location::from_address(&mapped_other_port).as_f64(),
            loc,
            "same /24, different port: one location"
        );
        let mapped_other_net: SocketAddr = "[::ffff:198.51.100.7]:5000".parse().unwrap();
        assert_ne!(
            Location::from_address(&mapped_other_net).as_f64(),
            loc,
            "different /24, same port: different locations"
        );
    }

    /// The mapping must not disturb the other IPv6 cases. A mapped LOOPBACK
    /// address takes the IPv4 loopback path, so its port still separates
    /// simulation peers. `::1` and an IPv4-COMPATIBLE `::a.b.c.d` are not
    /// IPv4-mapped and keep their IPv6-arm location (first 48 bits zero, so the
    /// port is mixed in); a future "simplify to `to_ipv4()`" would move both.
    #[test]
    fn mapping_leaves_loopback_and_ipv4_compatible_addresses_alone() {
        let loc = |s: &str| Location::from_address(&s.parse::<SocketAddr>().unwrap()).as_f64();
        assert_eq!(loc("[::ffff:127.0.0.1]:5000"), loc("127.0.0.1:5000"));
        assert_ne!(
            loc("[::ffff:127.0.0.1]:5000"),
            loc("[::ffff:127.0.0.1]:5001"),
            "a mapped loopback address still includes the port"
        );

        let ipv6_arm_zero_prefix =
            |port: u16| distribute_hash((port as u64) << 48) as f64 / u64::MAX as f64;
        assert_eq!(loc("[::1]:5000"), ipv6_arm_zero_prefix(5000));
        assert_eq!(loc("[::203.0.113.7]:5000"), ipv6_arm_zero_prefix(5000));
        assert_ne!(
            loc("[::203.0.113.7]:5000"),
            loc("203.0.113.7:5000"),
            "an IPv4-compatible address is not treated as its IPv4 address"
        );
    }

    #[test]
    fn location_deserialize_rejects_non_finite_and_out_of_range() {
        for bad in [
            f64::NAN,
            -f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            (-0.0_f64).next_down(),
            -0.0001,
            -1.0,
            1.0_f64.next_up(),
            1.0001,
            2.0,
        ] {
            assert!(
                Location::try_from(bad).is_err(),
                "TryFrom<f64> must reject invalid Location value {bad}"
            );
            let encoded = bincode::serialize(&bad).expect("f64 serializes");
            assert!(
                bincode::deserialize::<Location>(&encoded).is_err(),
                "bincode deserialize must reject invalid Location value {bad}"
            );
        }

        for bad_json in ["-0.1", "1.5"] {
            assert!(
                serde_json::from_str::<Location>(bad_json).is_err(),
                "json deserialize must reject invalid Location value {bad_json}"
            );
        }

        #[derive(serde::Deserialize)]
        struct TomlLoc {
            loc: Location,
        }
        let valid_toml: TomlLoc = toml::from_str("loc = 0.5").expect("valid toml deserializes");
        assert_eq!(valid_toml.loc.as_f64(), 0.5);
        for bad_toml in [
            "loc = nan",
            "loc = inf",
            "loc = -inf",
            "loc = -0.1",
            "loc = 1.1",
        ] {
            assert!(
                toml::from_str::<TomlLoc>(bad_toml).is_err(),
                "toml deserialize must reject `{bad_toml}`"
            );
        }
    }

    #[test]
    fn location_deserialize_preserves_wire_format_and_canonicalizes_neg_zero() {
        for valid in [0.0, 0.25, 0.5, 1.0] {
            let loc = Location::new(valid);
            let encoded = bincode::serialize(&loc).expect("Location serializes");
            assert_eq!(
                encoded,
                bincode::serialize(&valid).expect("f64 serializes"),
                "Location wire representation must remain a bare little-endian f64"
            );
            let decoded: Location =
                bincode::deserialize(&encoded).expect("valid Location deserializes");
            assert_eq!(decoded.as_f64().to_bits(), valid.to_bits());
        }

        for (json, expected) in [("0.0", 0.0_f64), ("-0.0", 0.0_f64), ("1.0", 1.0_f64)] {
            let decoded: Location =
                serde_json::from_str(json).expect("valid json Location deserializes");
            assert_eq!(decoded.as_f64().to_bits(), expected.to_bits());
        }

        let neg_zero_try = Location::try_from(-0.0_f64).expect("-0.0 is valid");
        assert_eq!(neg_zero_try.as_f64().to_bits(), 0.0_f64.to_bits());

        let neg_zero_bytes = bincode::serialize(&(-0.0_f64)).expect("-0.0 serializes");
        let decoded: Location =
            bincode::deserialize(&neg_zero_bytes).expect("-0.0 deserializes to +0.0");
        assert_eq!(decoded.as_f64().to_bits(), 0.0_f64.to_bits());
    }

    #[test]
    fn connect_msg_wire_rejects_non_finite_and_out_of_range_location() {
        use crate::message::Transaction;
        use crate::operations::connect::ConnectMsg;

        let msg = ConnectMsg::Rejected {
            id: Transaction::new::<ConnectMsg>(),
            desired_location: Location::new(0.25),
        };
        let valid_bytes = bincode::serialize(&msg).expect("ConnectMsg::Rejected serializes");
        let round_trip: ConnectMsg =
            bincode::deserialize(&valid_bytes).expect("valid ConnectMsg::Rejected deserializes");
        let ConnectMsg::Rejected {
            desired_location, ..
        } = round_trip
        else {
            panic!("unexpected variant: {round_trip:?}");
        };
        assert_eq!(desired_location.as_f64(), 0.25);

        let f64_tail = 0.25_f64.to_le_bytes();
        assert!(
            valid_bytes.ends_with(&f64_tail),
            "ConnectMsg::Rejected wire encoding should end with desired_location f64"
        );
        let prefix_len = valid_bytes.len() - f64_tail.len();

        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.1, 1.1] {
            let mut poisoned = valid_bytes[..prefix_len].to_vec();
            poisoned.extend_from_slice(&bad.to_le_bytes());
            assert!(
                bincode::deserialize::<ConnectMsg>(&poisoned).is_err(),
                "ConnectMsg wire decode must reject invalid desired_location {bad}"
            );
        }
    }

    #[test]
    fn location_hash_and_btreemap_canonicalize_neg_zero_and_handle_non_finite() {
        use std::collections::{BTreeMap, HashSet, hash_map::DefaultHasher};

        let neg_zero = Location(-0.0);
        let pos_zero = Location(0.0);
        let mut h1 = DefaultHasher::new();
        let mut h2 = DefaultHasher::new();
        neg_zero.hash(&mut h1);
        pos_zero.hash(&mut h2);
        assert_eq!(h1.finish(), h2.finish());

        let mut set = HashSet::new();
        set.insert(pos_zero);
        set.insert(neg_zero);
        assert_eq!(set.len(), 1);

        let mut map = BTreeMap::new();
        map.insert(pos_zero, 1usize);
        assert_eq!(map.get(&neg_zero), Some(&1));
        map.insert(neg_zero, 2usize);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get(&pos_zero), Some(&2));

        // Non-finite values constructed bypassing Deserialize still obey a total order.
        map.insert(Location(0.5), 3);
        map.insert(Location(f64::NAN), 4);
        map.insert(Location(f64::INFINITY), 5);
        map.insert(Location(f64::NEG_INFINITY), 6);
        assert_eq!(map.get(&Location(0.5)), Some(&3));
        assert_eq!(map.get(&Location(f64::INFINITY)), Some(&5));
        assert_eq!(map.get(&Location(f64::NEG_INFINITY)), Some(&6));
    }

    #[test]
    fn location_and_distance_cmp_are_total_and_never_panic() {
        use std::cmp::Ordering;

        let locs = [
            Location(f64::NEG_INFINITY),
            Location(-0.0),
            Location(0.0),
            Location(0.5),
            Location(1.0),
            Location(f64::INFINITY),
            Location(f64::NAN),
        ];
        for a in locs {
            assert_eq!(a.cmp(&a), Ordering::Equal);
            for b in locs {
                let ab = a.cmp(&b);
                let ba = b.cmp(&a);
                assert_eq!(ab, ba.reverse());
                assert_eq!(a.partial_cmp(&b), Some(ab));
            }
        }
        assert_eq!(Location(-0.0).cmp(&Location(0.0)), Ordering::Equal);
        assert!(Location(f64::NEG_INFINITY) < Location(0.0));
        assert!(Location(1.0) < Location(f64::INFINITY));

        let dists = [
            Distance(f64::NEG_INFINITY),
            Distance(-0.0),
            Distance(0.0),
            Distance(0.25),
            Distance(0.5),
            Distance(f64::INFINITY),
            Distance(f64::NAN),
        ];
        for a in dists {
            assert_eq!(a.cmp(&a), Ordering::Equal);
            for b in dists {
                let ab = a.cmp(&b);
                let ba = b.cmp(&a);
                assert_eq!(ab, ba.reverse());
                assert_eq!(a.partial_cmp(&b), Some(ab));
            }
        }
        assert_eq!(Distance(-0.0).cmp(&Distance(0.0)), Ordering::Equal);
    }

    #[test]
    fn location_property_roundtrip_for_arithmetic_and_derived_locations() {
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

        let assert_roundtrip = |loc: Location, label: &str| {
            let v = loc.as_f64();
            let validated = Location::try_from(v)
                .unwrap_or_else(|e| panic!("{label}: Location::try_from({v}) failed: {e}"));
            let encoded = bincode::serialize(&loc).expect("bincode serialize");
            let decoded: Location = bincode::deserialize(&encoded)
                .unwrap_or_else(|e| panic!("{label}: bincode deserialize({v}) failed: {e}"));
            assert_eq!(
                decoded.as_f64().to_bits(),
                validated.as_f64().to_bits(),
                "{label}: bincode round-trip mismatch for {v}"
            );

            let json = serde_json::to_string(&loc).expect("json serialize");
            let json_decoded: Location = serde_json::from_str(&json)
                .unwrap_or_else(|e| panic!("{label}: json deserialize({json}) failed: {e}"));
            assert!(
                json_decoded.as_f64().is_finite() && (0.0..=1.0).contains(&json_decoded.as_f64()),
                "{label}: json round-trip out of range for {v}"
            );
        };

        // 1. IPv4, loopback, IPv6, and IPv4-mapped IPv6 derived locations.
        for i in 0u32..2_000 {
            let a = ((i.wrapping_mul(2654435761)) >> 24) as u8;
            let b = ((i.wrapping_mul(2246822519)) >> 16) as u8;
            let c = ((i.wrapping_mul(3266489917)) >> 8) as u8;
            let port = (i as u16).wrapping_mul(37).saturating_add(1024);

            let v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(a, b, c, 1)), port);
            assert_roundtrip(Location::from_address(&v4), "ipv4");

            let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
            assert_roundtrip(Location::from_address(&loopback), "loopback-v4");

            let mapped =
                SocketAddr::new(IpAddr::V6(Ipv4Addr::new(a, b, c, 1).to_ipv6_mapped()), port);
            assert_roundtrip(Location::from_address(&mapped), "ipv4-mapped-v6");

            let v6 = SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(
                    u16::from_be_bytes([a, b]),
                    u16::from_be_bytes([b, c]),
                    u16::from_be_bytes([c, a]),
                    0,
                    0,
                    0,
                    0,
                    1,
                )),
                port,
            );
            assert_roundtrip(Location::from_address(&v6), "ipv6");
        }

        // 2. Contract-key derived locations.
        for i in 0u32..1_000 {
            let mut key_bytes = [0u8; 32];
            for (j, slot) in key_bytes.iter_mut().enumerate() {
                *slot = (i.wrapping_mul(31).wrapping_add(j as u32 * 17)) as u8;
            }
            assert_roundtrip(Location::from_contract_key(&key_bytes), "contract-key");
        }

        // 3. Arithmetic-derived locations (`new_rounded` and rational fractions).
        for n in -200i32..=200 {
            let raw = (n as f64) * 0.137;
            assert_roundtrip(Location::new_rounded(raw), "new_rounded");
        }
        for n in 0u64..=1_000 {
            assert_roundtrip(Location::new(n as f64 / 1_000.0), "rational");
        }
    }

    #[test]
    fn location_eq_ord_hash_consistency_and_documented_epsilon_gap() {
        use std::cmp::Ordering;
        use std::collections::hash_map::DefaultHasher;

        let hash_of = |loc: Location| -> u64 {
            let mut h = DefaultHasher::new();
            loc.hash(&mut h);
            h.finish()
        };

        // For any pair with `a.cmp(&b) == Equal`, both `Hash` and `PartialEq` agree.
        let sample = [
            Location(-0.0),
            Location(0.0),
            Location(f64::MIN_POSITIVE),
            Location(0.25),
            Location(0.5),
            Location(0.75),
            Location(1.0),
        ];
        for a in sample {
            for b in sample {
                if a.cmp(&b) == Ordering::Equal {
                    assert_eq!(hash_of(a), hash_of(b), "Ord==Equal must imply same Hash");
                    assert_eq!(a, b, "Ord==Equal must imply PartialEq==true");
                }
            }
        }

        // Documented pre-existing epsilon tolerance in PartialEq vs exact Ord/Hash:
        // values within `f64::EPSILON` compare equal via `==` while remaining
        // ordered and hashed by exact IEEE-754 bits.
        let base = Location(0.5);
        let nudged = Location(0.5 + f64::EPSILON / 2.0);
        assert_eq!(base, nudged);
        assert_eq!(base.cmp(&nudged), Ordering::Less);
        assert_ne!(hash_of(base), hash_of(nudged));
    }
}
