//! Fault injection configuration for simulation testing.
//!
//! This module provides configuration for injecting various faults:
//! - Message loss (random drops), network-wide or per node
//! - Latency variation
//! - Network partitions
//! - Node crashes
//! - QUIC-class datagram drops between two peers

use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    ops::Range,
    time::Duration,
};

use crate::config::GlobalRng;

use super::rng::SimulationRng;

/// A network partition between sets of peers.
#[derive(Debug, Clone)]
pub struct Partition {
    /// One side of the partition
    pub side_a: HashSet<SocketAddr>,
    /// Other side of the partition
    pub side_b: HashSet<SocketAddr>,
    /// When the partition started (virtual nanos)
    pub start_time: u64,
    /// When the partition heals (virtual nanos), None for permanent
    pub heal_time: Option<u64>,
}

impl Partition {
    /// Creates a new partition between two sets of peers.
    pub fn new(side_a: HashSet<SocketAddr>, side_b: HashSet<SocketAddr>) -> Self {
        Self {
            side_a,
            side_b,
            start_time: 0,
            heal_time: None,
        }
    }

    /// Creates a partition that heals after the given duration.
    pub fn with_duration(mut self, start_time: u64, duration: Duration) -> Self {
        self.start_time = start_time;
        self.heal_time = Some(start_time + duration.as_nanos() as u64);
        self
    }

    /// Creates a permanent partition.
    pub fn permanent(mut self, start_time: u64) -> Self {
        self.start_time = start_time;
        self.heal_time = None;
        self
    }

    /// Checks if this partition blocks communication between two peers at the given time.
    pub fn blocks(&self, from: &SocketAddr, to: &SocketAddr, current_time: u64) -> bool {
        // Check if partition is active
        if current_time < self.start_time {
            return false;
        }
        if let Some(heal_time) = self.heal_time {
            if current_time >= heal_time {
                return false;
            }
        }

        // Check if peers are on opposite sides
        (self.side_a.contains(from) && self.side_b.contains(to))
            || (self.side_b.contains(from) && self.side_a.contains(to))
    }

    /// Returns true if this partition has healed by the given time.
    pub fn is_healed(&self, current_time: u64) -> bool {
        if let Some(heal_time) = self.heal_time {
            current_time >= heal_time
        } else {
            false
        }
    }
}

/// Drops the QUIC-class datagrams between two peers, in both directions,
/// from a virtual time on. A datagram is QUIC-class when the transport's
/// demux would hand it to the QUIC endpoint (its first byte, the same
/// classifier the demux uses); every other datagram between the pair, and
/// every datagram before `from_nanos`, is delivered as without the rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuicDatagramDrop {
    /// One peer of the pair.
    pub a: SocketAddr,
    /// The other peer of the pair.
    pub b: SocketAddr,
    /// Virtual time (nanos) from which the rule drops.
    pub from_nanos: u64,
}

impl QuicDatagramDrop {
    /// A rule for the pair `a`, `b` from virtual time `from_nanos`.
    pub fn new(a: SocketAddr, b: SocketAddr, from_nanos: u64) -> Self {
        Self { a, b, from_nanos }
    }

    /// Whether this rule drops `datagram` sent from `from` to `to` at
    /// virtual time `now`.
    pub fn drops(&self, from: &SocketAddr, to: &SocketAddr, datagram: &[u8], now: u64) -> bool {
        use crate::transport::demux::classify;
        use crate::transport::metrics::DemuxClass;
        now >= self.from_nanos
            && ((*from == self.a && *to == self.b) || (*from == self.b && *to == self.a))
            && classify(datagram) == DemuxClass::Quic
    }
}

/// A [`QuicDatagramDrop`] that first lets `after_bytes` of the pair's
/// QUIC-class datagrams through from the rule's start, both directions counted
/// together, and drops from the next datagram on. A test cuts a pair in the
/// middle of a transfer this way, by how much has moved rather than by a time
/// that depends on when the transfer started. Its count is kept by whoever
/// applies it (the network's fault injector), so the rule itself stays a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuicDatagramCut {
    /// Which datagrams the cut governs, and from when.
    pub rule: QuicDatagramDrop,
    /// Bytes delivered from the rule's start before it drops.
    pub after_bytes: u64,
}

impl QuicDatagramCut {
    /// Whether the cut drops `datagram` sent from `from` to `to` at virtual
    /// time `now`, with `seen` the bytes it has let through so far, which a
    /// datagram it lets through adds to.
    pub fn drops(
        &self,
        seen: &mut u64,
        from: &SocketAddr,
        to: &SocketAddr,
        datagram: &[u8],
        now: u64,
    ) -> bool {
        if !self.rule.drops(from, to, datagram, now) {
            return false;
        }
        if *seen >= self.after_bytes {
            return true;
        }
        *seen += datagram.len() as u64;
        false
    }
}

/// Configuration for fault injection during simulation.
#[derive(Debug, Clone)]
pub struct FaultConfig {
    /// Probability of dropping a message (0.0 to 1.0)
    pub message_loss_rate: f64,
    /// Range of latency to add to message delivery. An empty or inverted
    /// range (`end <= start`) means a fixed latency of `start`.
    pub latency_range: Option<Range<Duration>>,
    /// Active network partitions
    pub partitions: Vec<Partition>,
    /// Set of crashed nodes (no messages sent or received)
    pub crashed_nodes: HashSet<SocketAddr>,
    /// Probability of a node crashing per time step.
    ///
    /// No simulation runner applies this rate: nothing calls
    /// [`FaultConfig::maybe_crash_node`] on a schedule. Crash nodes explicitly
    /// (`crash_node`, `SimOperation::CrashNode`) or use the direct runner's
    /// `ChurnConfig` instead.
    pub node_crash_rate: f64,
    /// Rules that drop QUIC-class datagrams between a pair of peers.
    pub quic_datagram_drops: Vec<QuicDatagramDrop>,
    /// Loss on one node's own link: the probability that a datagram sent
    /// FROM or TO that node is dropped (a peer on bad wifi loses in both
    /// directions). A datagram between two such nodes passes only if it
    /// survives both. Applied on top of `message_loss_rate`, and counted
    /// separately (`messages_dropped_node_loss`).
    pub node_loss_rates: HashMap<SocketAddr, f64>,
}

impl Default for FaultConfig {
    fn default() -> Self {
        Self {
            message_loss_rate: 0.0,
            latency_range: None,
            partitions: Vec::new(),
            crashed_nodes: HashSet::new(),
            node_crash_rate: 0.0,
            quic_datagram_drops: Vec::new(),
            node_loss_rates: HashMap::new(),
        }
    }
}

impl FaultConfig {
    /// Creates a new empty fault configuration (no faults).
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a builder for fluent configuration.
    pub fn builder() -> FaultConfigBuilder {
        FaultConfigBuilder::new()
    }

    /// Returns true if a message should be dropped.
    ///
    /// Draws from `rng` only when the rate is above zero. A rate set directly
    /// on the field outside `[0, 1]` is clamped and NaN reads as 0, so this
    /// cannot panic on the datagram path.
    pub fn should_drop_message(&self, rng: &SimulationRng) -> bool {
        let rate = self.effective_loss_rate();
        rate > 0.0 && rng.gen_bool(rate)
    }

    /// Returns true if a datagram from `from` to `to` is lost to either
    /// end's own link (`node_loss_rates`).
    ///
    /// Draws from `rng` only when one of the two has a rate above zero, so a
    /// network with no per-node loss keeps its exact trajectory. Rates set
    /// directly on the field are clamped to `[0, 1]`, NaN read as 0.
    pub fn should_drop_for_node_loss(
        &self,
        from: &SocketAddr,
        to: &SocketAddr,
        rng: &SimulationRng,
    ) -> bool {
        if self.node_loss_rates.is_empty() {
            return false;
        }
        let rate_of = |addr: &SocketAddr| {
            self.node_loss_rates
                .get(addr)
                .map_or(0.0, |rate| clamp_rate(*rate))
        };
        // Independent losses at the two ends: the datagram survives only if
        // it survives both.
        let survive = (1.0 - rate_of(from)) * (1.0 - rate_of(to));
        let rate = (1.0 - survive).clamp(0.0, 1.0);
        rate > 0.0 && rng.gen_bool(rate)
    }

    /// `message_loss_rate` clamped to `[0, 1]`, with NaN read as 0.
    fn effective_loss_rate(&self) -> f64 {
        if self.message_loss_rate.is_nan() {
            0.0
        } else {
            self.message_loss_rate.clamp(0.0, 1.0)
        }
    }

    /// Returns true if a message should be dropped, using thread-local RNG.
    ///
    /// This is useful for the in-memory transport bridge where we don't
    /// have access to the simulation's deterministic RNG.
    /// Note: Uses GlobalRng which is deterministic when a seed is set.
    pub fn should_drop_message_random(&self) -> bool {
        let rate = self.effective_loss_rate();
        rate > 0.0 && GlobalRng::random_bool(rate)
    }

    /// Generates a latency duration for a message.
    ///
    /// Returns None if no latency range is configured. A range at most 1 ns
    /// wide (what `fixed_latency` stores), empty or inverted returns its
    /// `start` without drawing: a draw could only give `start`, and skipping
    /// it keeps a fixed latency from shifting the loss draws that share the
    /// RNG. A range set directly on the field cannot panic either.
    pub fn generate_latency(&self, rng: &SimulationRng) -> Option<Duration> {
        self.latency_range.as_ref().map(|range| {
            if range.end.saturating_sub(range.start) <= Duration::from_nanos(1) {
                range.start
            } else {
                rng.gen_duration(range.clone())
            }
        })
    }

    /// Returns the base latency (minimum of range) or zero.
    pub fn base_latency(&self) -> Duration {
        self.latency_range
            .as_ref()
            .map(|r| r.start)
            .unwrap_or(Duration::ZERO)
    }

    /// Checks if communication between two peers is blocked by a partition.
    pub fn is_partitioned(&self, from: &SocketAddr, to: &SocketAddr, current_time: u64) -> bool {
        self.partitions
            .iter()
            .any(|p| p.blocks(from, to, current_time))
    }

    /// Checks if a QUIC-class datagram rule drops `datagram` from `from` to
    /// `to` at virtual time `now`.
    pub fn drops_quic_datagram(
        &self,
        from: &SocketAddr,
        to: &SocketAddr,
        datagram: &[u8],
        now: u64,
    ) -> bool {
        self.quic_datagram_drops
            .iter()
            .any(|rule| rule.drops(from, to, datagram, now))
    }

    /// Adds a rule that drops QUIC-class datagrams between a pair of peers.
    pub fn add_quic_datagram_drop(&mut self, rule: QuicDatagramDrop) {
        self.quic_datagram_drops.push(rule);
    }

    /// Checks if a node has crashed.
    pub fn is_crashed(&self, addr: &SocketAddr) -> bool {
        self.crashed_nodes.contains(addr)
    }

    /// Checks if a message can be delivered (not dropped, not partitioned, nodes not crashed).
    pub fn can_deliver(
        &self,
        from: &SocketAddr,
        to: &SocketAddr,
        current_time: u64,
        rng: &SimulationRng,
    ) -> bool {
        // Check for crashed nodes
        if self.is_crashed(from) || self.is_crashed(to) {
            return false;
        }

        // Check for partitions
        if self.is_partitioned(from, to, current_time) {
            return false;
        }

        // Check for random drop
        if self.should_drop_message(rng) {
            return false;
        }

        true
    }

    /// Adds a partition to the configuration.
    pub fn add_partition(&mut self, partition: Partition) {
        self.partitions.push(partition);
    }

    /// Crashes a node.
    pub fn crash_node(&mut self, addr: SocketAddr) {
        self.crashed_nodes.insert(addr);
    }

    /// Recovers a crashed node.
    pub fn recover_node(&mut self, addr: &SocketAddr) {
        self.crashed_nodes.remove(addr);
    }

    /// Removes healed partitions.
    pub fn cleanup_healed_partitions(&mut self, current_time: u64) {
        self.partitions.retain(|p| !p.is_healed(current_time));
    }

    /// Potentially crashes a node based on crash rate.
    pub fn maybe_crash_node(&mut self, addr: SocketAddr, rng: &SimulationRng) -> bool {
        if self.node_crash_rate > 0.0 && rng.gen_bool(self.node_crash_rate) {
            self.crashed_nodes.insert(addr);
            true
        } else {
            false
        }
    }
}

/// Builder for creating FaultConfig with fluent API.
#[derive(Debug, Default)]
pub struct FaultConfigBuilder {
    config: FaultConfig,
}

impl FaultConfigBuilder {
    /// Creates a new builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the message loss rate (0.0 to 1.0).
    pub fn message_loss_rate(mut self, rate: f64) -> Self {
        self.config.message_loss_rate = if rate.is_nan() {
            0.0
        } else {
            rate.clamp(0.0, 1.0)
        };
        self
    }

    /// Sets the latency range for message delivery.
    ///
    /// An empty or inverted range (`end <= start`) is treated as a fixed
    /// latency of `start` (see [`Self::fixed_latency`]).
    pub fn latency_range(self, range: Range<Duration>) -> Self {
        if range.end <= range.start {
            return self.fixed_latency(range.start);
        }
        let mut builder = self;
        builder.config.latency_range = Some(range);
        builder
    }

    /// Sets fixed latency for message delivery.
    pub fn fixed_latency(mut self, latency: Duration) -> Self {
        let epsilon = Duration::from_nanos(1);
        self.config.latency_range = Some(latency..latency.saturating_add(epsilon));
        self
    }

    /// Adds a network partition.
    pub fn partition(mut self, partition: Partition) -> Self {
        self.config.partitions.push(partition);
        self
    }

    /// Marks a node as crashed.
    pub fn crashed_node(mut self, addr: SocketAddr) -> Self {
        self.config.crashed_nodes.insert(addr);
        self
    }

    /// Sets the node crash rate per step.
    pub fn node_crash_rate(mut self, rate: f64) -> Self {
        self.config.node_crash_rate = rate.clamp(0.0, 1.0);
        self
    }

    /// Adds a rule that drops QUIC-class datagrams between a pair of peers.
    pub fn quic_datagram_drop(mut self, rule: QuicDatagramDrop) -> Self {
        self.config.quic_datagram_drops.push(rule);
        self
    }

    /// Makes `node`'s own link lossy: every datagram from or to it is dropped
    /// with probability `rate` (0.0 to 1.0; NaN reads as 0).
    pub fn node_loss_rate(mut self, node: SocketAddr, rate: f64) -> Self {
        self.config.node_loss_rates.insert(node, clamp_rate(rate));
        self
    }

    /// Builds the FaultConfig.
    pub fn build(self) -> FaultConfig {
        self.config
    }
}

/// A probability clamped to `[0, 1]`, with NaN read as 0.
fn clamp_rate(rate: f64) -> f64 {
    if rate.is_nan() {
        0.0
    } else {
        rate.clamp(0.0, 1.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    /// The rule drops only QUIC-class datagrams, only between its pair (both
    /// directions), and only from its start time.
    #[test]
    fn quic_datagram_drop_is_scoped_by_class_pair_and_time() {
        const T: u64 = 5_000;
        let config = FaultConfig::builder()
            .quic_datagram_drop(QuicDatagramDrop::new(addr(1), addr(2), T))
            .build();
        // A QUIC long header, a QUIC short header, and the UDP transport's
        // two type bytes plus one byte that is neither.
        let (quic_long, quic_short) = ([0xC0u8, 0, 0, 0, 1], [0x40u8, 7, 7]);
        let (intro, symmetric, other) = ([0x01u8, 9], [0x02u8, 9], [0x00u8, 9]);
        for (from, to) in [(addr(1), addr(2)), (addr(2), addr(1))] {
            for now in [T, T + 1, u64::MAX] {
                assert!(config.drops_quic_datagram(&from, &to, &quic_long, now));
                assert!(config.drops_quic_datagram(&from, &to, &quic_short, now));
                for legacy in [&intro[..], &symmetric[..], &other[..], &[]] {
                    assert!(
                        !config.drops_quic_datagram(&from, &to, legacy, now),
                        "{legacy:?} is not QUIC-class"
                    );
                }
            }
            assert!(
                !config.drops_quic_datagram(&from, &to, &quic_long, T - 1),
                "before T nothing is dropped"
            );
        }
        for (from, to) in [(addr(1), addr(3)), (addr(3), addr(2)), (addr(3), addr(4))] {
            assert!(
                !config.drops_quic_datagram(&from, &to, &quic_long, T),
                "{from} -> {to} is not the pair"
            );
        }
        assert!(!FaultConfig::new().drops_quic_datagram(&addr(1), &addr(2), &quic_long, T));
    }

    /// A cut lets `after_bytes` of the pair's QUIC datagrams through from its
    /// start, both directions together, and drops every one after. Datagrams
    /// before the start, of another class or of another pair are neither
    /// dropped nor counted.
    #[test]
    fn a_quic_datagram_cut_counts_only_what_it_governs() {
        const T: u64 = 5_000;
        let cut = QuicDatagramCut {
            rule: QuicDatagramDrop::new(addr(1), addr(2), T),
            after_bytes: 250,
        };
        let mut seen = 0;
        let quic = [0x40u8; 100];
        let legacy = [0x02u8; 100];
        let mut drops = |from, to, datagram: &[u8], now| {
            cut.drops(&mut seen, &addr(from), &addr(to), datagram, now)
        };
        // Not counted: too early, not QUIC, not the pair.
        assert!(!drops(1, 2, &quic, T - 1));
        assert!(!drops(1, 2, &legacy, T));
        assert!(!drops(1, 3, &quic, T));
        // 100, 200, then 300: the third crosses 250 and is still delivered.
        assert!(!drops(1, 2, &quic, T));
        assert!(!drops(2, 1, &quic, T));
        assert!(!drops(1, 2, &quic, T));
        for _ in 0..3 {
            assert!(drops(2, 1, &quic, T + 1));
            assert!(!drops(2, 1, &legacy, T + 1));
        }
        assert_eq!(seen, 300);
    }

    #[test]
    fn test_no_faults_by_default() {
        let config = FaultConfig::new();
        let rng = SimulationRng::new(42);

        assert!(config.can_deliver(&addr(1000), &addr(2000), 0, &rng));
    }

    #[test]
    fn test_message_loss() {
        let config = FaultConfig::builder()
            .message_loss_rate(1.0) // 100% loss
            .build();
        let rng = SimulationRng::new(42);

        // Should always drop with 100% loss rate
        for _ in 0..100 {
            assert!(config.should_drop_message(&rng));
        }
    }

    #[test]
    fn test_message_loss_zero() {
        let config = FaultConfig::builder().message_loss_rate(0.0).build();
        let rng = SimulationRng::new(42);

        // Should never drop with 0% loss rate
        for _ in 0..100 {
            assert!(!config.should_drop_message(&rng));
        }
    }

    #[test]
    fn test_latency_generation() {
        let config = FaultConfig::builder()
            .latency_range(Duration::from_millis(10)..Duration::from_millis(100))
            .build();
        let rng = SimulationRng::new(42);

        for _ in 0..100 {
            let latency = config.generate_latency(&rng).unwrap();
            assert!(latency >= Duration::from_millis(10));
            assert!(latency < Duration::from_millis(100));
        }
    }

    /// An empty range (`min == max`, as `fdev --latency-min 50 --latency-max 50`
    /// builds) used to reach `random_range(start..start)` and panic on the
    /// first datagram. It is a fixed latency of `start`.
    #[test]
    fn latency_range_empty_is_fixed_latency() {
        let ms50 = Duration::from_millis(50);
        let config = FaultConfig::builder().latency_range(ms50..ms50).build();
        // The builder stores a drawable range, not the empty one.
        let stored = config.latency_range.clone().unwrap();
        assert!(stored.start < stored.end, "stored {stored:?}");
        let rng = SimulationRng::new(42);
        for _ in 0..100 {
            assert_eq!(config.generate_latency(&rng), Some(ms50));
        }

        let zero = FaultConfig::builder()
            .latency_range(Duration::ZERO..Duration::ZERO)
            .build();
        assert_eq!(zero.generate_latency(&rng), Some(Duration::ZERO));
    }

    /// An inverted range (`min > max`) is a fixed latency of `start`, not a panic.
    #[test]
    fn latency_range_inverted_is_fixed_latency() {
        let config = FaultConfig::builder()
            .latency_range(Duration::from_millis(80)..Duration::from_millis(20))
            .build();
        let stored = config.latency_range.clone().unwrap();
        assert!(stored.start < stored.end, "stored {stored:?}");
        let rng = SimulationRng::new(42);
        for _ in 0..100 {
            assert_eq!(
                config.generate_latency(&rng),
                Some(Duration::from_millis(80))
            );
        }
    }

    /// A range written straight into the public field, bypassing the builder,
    /// must not panic either: `generate_latency` runs inside the delivery
    /// callback with the injector lock held, so a panic would poison it.
    #[test]
    fn fixed_latency_draws_no_rng() {
        use rand::RngCore;
        let config = FaultConfig::builder()
            .fixed_latency(Duration::from_millis(30))
            .build();
        let rng = SimulationRng::new(5);
        for _ in 0..100 {
            assert_eq!(
                config.generate_latency(&rng),
                Some(Duration::from_millis(30))
            );
        }
        assert_eq!(
            rng.lock().next_u64(),
            SimulationRng::new(5).lock().next_u64(),
            "a fixed latency must not advance the RNG the loss draws share"
        );
        // A range 2 ns wide is still drawn from.
        let config = FaultConfig::builder()
            .latency_range(Duration::from_millis(30)..Duration::from_nanos(30_000_002))
            .build();
        let rng = SimulationRng::new(5);
        config.generate_latency(&rng);
        assert_ne!(
            rng.lock().next_u64(),
            SimulationRng::new(5).lock().next_u64()
        );
    }

    /// Per-node loss applies to datagrams from or to the node, combines the two
    /// ends' rates, clamps a bad rate, and draws nothing for a clean pair.
    #[test]
    fn node_loss_rates_apply_to_either_end_and_are_clamped() {
        use rand::RngCore;
        let rng = SimulationRng::new(9);
        let (lossy, other, clean_a, clean_b) = (addr(1), addr(2), addr(3), addr(4));
        let config = FaultConfig::builder()
            .node_loss_rate(lossy, 1.0)
            .node_loss_rate(other, f64::NAN)
            .build();
        assert_eq!(config.node_loss_rates[&other], 0.0, "NaN reads as 0");
        assert!(config.should_drop_for_node_loss(&lossy, &clean_a, &rng));
        assert!(config.should_drop_for_node_loss(&clean_a, &lossy, &rng));
        assert!(!config.should_drop_for_node_loss(&other, &clean_a, &rng));

        let untouched = SimulationRng::new(9).lock().next_u64();
        let rng = SimulationRng::new(9);
        assert!(!config.should_drop_for_node_loss(&clean_a, &clean_b, &rng));
        assert_eq!(
            rng.lock().next_u64(),
            untouched,
            "a clean pair draws nothing from the RNG"
        );

        // Two ends at 50% each: a datagram survives 25% of the time.
        let half = FaultConfig::builder()
            .node_loss_rate(clean_a, 0.5)
            .node_loss_rate(clean_b, 0.5)
            .build();
        let rng = SimulationRng::new(11);
        let dropped = (0..10_000)
            .filter(|_| half.should_drop_for_node_loss(&clean_a, &clean_b, &rng))
            .count();
        assert!((7_200..=7_800).contains(&dropped), "{dropped}");

        // A rate set directly on the field is clamped too.
        let mut direct = FaultConfig::default();
        direct.node_loss_rates.insert(lossy, 3.0);
        assert!(direct.should_drop_for_node_loss(&lossy, &clean_a, &rng));
    }

    #[test]
    fn a_loss_rate_outside_zero_to_one_does_not_panic() {
        let rng = SimulationRng::new(3);
        let with_rate = |rate: f64| FaultConfig {
            message_loss_rate: rate,
            ..FaultConfig::default()
        };
        assert!((0..100).all(|_| with_rate(2.0).should_drop_message(&rng)));
        assert!((0..100).all(|_| !with_rate(-0.5).should_drop_message(&rng)));
        assert!((0..100).all(|_| !with_rate(f64::NAN).should_drop_message(&rng)));
        assert_eq!(
            FaultConfig::builder()
                .message_loss_rate(f64::NAN)
                .build()
                .message_loss_rate,
            0.0
        );
    }

    #[test]
    fn generate_latency_on_a_directly_set_empty_range_does_not_panic() {
        let ms30 = Duration::from_millis(30);
        let config = FaultConfig {
            latency_range: Some(ms30..Duration::from_millis(10)),
            ..FaultConfig::default()
        };
        let rng = SimulationRng::new(7);
        assert_eq!(config.generate_latency(&rng), Some(ms30));
        let config = FaultConfig {
            latency_range: Some(ms30..ms30),
            ..FaultConfig::default()
        };
        assert_eq!(config.generate_latency(&rng), Some(ms30));
    }

    #[test]
    fn test_partition_blocks() {
        let mut side_a = HashSet::new();
        side_a.insert(addr(1000));
        side_a.insert(addr(1001));

        let mut side_b = HashSet::new();
        side_b.insert(addr(2000));
        side_b.insert(addr(2001));

        let partition = Partition::new(side_a, side_b).permanent(0);

        // Cross-partition messages blocked
        assert!(partition.blocks(&addr(1000), &addr(2000), 100));
        assert!(partition.blocks(&addr(2000), &addr(1000), 100));

        // Same-side messages not blocked
        assert!(!partition.blocks(&addr(1000), &addr(1001), 100));
        assert!(!partition.blocks(&addr(2000), &addr(2001), 100));

        // Messages to/from non-partition nodes not blocked
        assert!(!partition.blocks(&addr(3000), &addr(1000), 100));
    }

    #[test]
    fn test_partition_with_duration() {
        let mut side_a = HashSet::new();
        side_a.insert(addr(1000));

        let mut side_b = HashSet::new();
        side_b.insert(addr(2000));

        let partition =
            Partition::new(side_a, side_b).with_duration(100, Duration::from_nanos(500));

        // Before partition starts
        assert!(!partition.blocks(&addr(1000), &addr(2000), 50));

        // During partition
        assert!(partition.blocks(&addr(1000), &addr(2000), 200));

        // After partition heals
        assert!(!partition.blocks(&addr(1000), &addr(2000), 700));
    }

    #[test]
    fn test_crashed_node() {
        let config = FaultConfig::builder().crashed_node(addr(1000)).build();
        let rng = SimulationRng::new(42);

        // Messages from crashed node blocked
        assert!(!config.can_deliver(&addr(1000), &addr(2000), 0, &rng));

        // Messages to crashed node blocked
        assert!(!config.can_deliver(&addr(2000), &addr(1000), 0, &rng));

        // Messages between non-crashed nodes allowed
        assert!(config.can_deliver(&addr(2000), &addr(3000), 0, &rng));
    }

    #[test]
    fn test_crash_recovery() {
        let mut config = FaultConfig::new();
        config.crash_node(addr(1000));

        assert!(config.is_crashed(&addr(1000)));

        config.recover_node(&addr(1000));

        assert!(!config.is_crashed(&addr(1000)));
    }

    #[test]
    fn test_partition_cleanup() {
        let mut config = FaultConfig::new();

        let mut side_a = HashSet::new();
        side_a.insert(addr(1000));

        let mut side_b = HashSet::new();
        side_b.insert(addr(2000));

        config.add_partition(
            Partition::new(side_a.clone(), side_b.clone())
                .with_duration(0, Duration::from_nanos(100)),
        );

        config.add_partition(Partition::new(side_a, side_b).permanent(0));

        assert_eq!(config.partitions.len(), 2);

        config.cleanup_healed_partitions(200);

        assert_eq!(config.partitions.len(), 1); // Only permanent remains
    }

    #[test]
    fn test_builder() {
        let mut side_a = HashSet::new();
        side_a.insert(addr(1000));

        let mut side_b = HashSet::new();
        side_b.insert(addr(2000));

        let config = FaultConfig::builder()
            .message_loss_rate(0.1)
            .latency_range(Duration::from_millis(10)..Duration::from_millis(50))
            .partition(Partition::new(side_a, side_b))
            .crashed_node(addr(3000))
            .node_crash_rate(0.01)
            .build();

        assert_eq!(config.message_loss_rate, 0.1);
        assert!(config.latency_range.is_some());
        assert_eq!(config.partitions.len(), 1);
        assert!(config.crashed_nodes.contains(&addr(3000)));
        assert_eq!(config.node_crash_rate, 0.01);
    }

    #[test]
    fn test_fault_config_determinism() {
        let config = FaultConfig::builder().message_loss_rate(0.3).build();

        let rng1 = SimulationRng::new(12345);
        let rng2 = SimulationRng::new(12345);

        let decisions1: Vec<bool> = (0..100)
            .map(|_| config.should_drop_message(&rng1))
            .collect();
        let decisions2: Vec<bool> = (0..100)
            .map(|_| config.should_drop_message(&rng2))
            .collect();

        assert_eq!(
            decisions1, decisions2,
            "Fault decisions should be deterministic with same seed"
        );
    }

    #[test]
    fn test_crashed_node_blocks_messages() {
        let config = FaultConfig::builder().crashed_node(addr(1000)).build();
        let rng = SimulationRng::new(42);

        // Messages to/from crashed node are blocked
        assert!(!config.can_deliver(&addr(1000), &addr(2000), 0, &rng));
        assert!(!config.can_deliver(&addr(2000), &addr(1000), 0, &rng));
        // Messages between healthy nodes are allowed
        assert!(config.can_deliver(&addr(2000), &addr(3000), 0, &rng));
    }
}
