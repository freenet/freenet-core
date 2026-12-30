//! Bounded, privacy-conscious observation telemetry for hosting decisions (#6636).
//!
//! Captures two signals needed to validate and calibrate the unified hosting
//! decision without unbounded memory growth or per-event collector spam:
//!
//! 1. **Per-contract eviction observations**: fixed-capacity ring buffer of
//!    recent eviction decisions carrying only a 4-byte contract-ID prefix,
//!    ring distance, reason, size, age, separate client/transit read counts,
//!    and subscriber counts.
//! 2. **Forwarded GET outcome observations**: outcomes observed at the GET
//!    relay boundary (`Found`, `NotFound`, `Timeout`, `SendFailure`,
//!    `WrongReply`) tagged with this node's ring distance to the key and
//!    whether the contract was hosted locally prior to forwarding. Maintains
//!    both a bounded recent ring buffer and fixed distance-bucket aggregates
//!    so the distance-conditioned alternative retrievability estimator
//!    `P(success | !hosted, d)` can be calibrated and evaluated directly.

use std::collections::VecDeque;

use freenet_stdlib::prelude::ContractKey;

/// Maximum per-contract eviction records retained in memory (~12 KiB bound,
/// enough to cover several eviction bursts between 5-minute snapshot logs).
pub const MAX_EVICTION_OBSERVATIONS: usize = 256;

/// Maximum forwarded-GET outcome records retained in memory (~12 KiB bound,
/// retaining a dense local window alongside the lifetime per-bucket counters).
pub const MAX_FORWARDED_GET_OBSERVATIONS: usize = 512;

/// Number of fixed ring-distance buckets for forwarded-GET outcome summaries.
pub const DISTANCE_BUCKET_COUNT: usize = 8;

/// Upper ring-distance bounds (in `[0.0, 0.5]`) for [`DISTANCE_BUCKET_COUNT`].
pub const DISTANCE_BUCKET_UPPER_BOUNDS: [f64; DISTANCE_BUCKET_COUNT] =
    [0.005, 0.015, 0.030, 0.060, 0.100, 0.200, 0.350, 0.500];

/// Map a ring distance in `[0.0, 0.5]` to its fixed bucket index.
#[inline]
pub fn distance_bucket(distance: f64) -> usize {
    let d = if distance.is_finite() {
        distance.clamp(0.0, 0.5)
    } else {
        0.5
    };
    for (idx, &upper) in DISTANCE_BUCKET_UPPER_BOUNDS.iter().enumerate() {
        if d <= upper {
            return idx;
        }
    }
    DISTANCE_BUCKET_COUNT - 1
}

use super::decision::ResourceAxis;

/// Primary binding resource axis that drove a unified hosting eviction (#6636).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictionObservationReason {
    /// Evicted while disk/state bytes was the dominant overloaded resource axis.
    DiskBytes,
    /// Evicted while resident memory overhead was the dominant overloaded axis.
    ResidentMemBytes,
    /// Evicted while update execution CPU rate was the dominant overloaded axis.
    UpdateCpuMicrosPerSec,
    /// Evicted while broadcast fan-out bandwidth rate was the dominant overloaded axis.
    FanoutBandwidthBytesPerSec,
    /// Evicted while broadcast update message rate was the dominant overloaded axis.
    UpdateMsgRatePerSec,
    /// Evicted while the Tier-0 (unsubscribed) contract count bound was the dominant overloaded axis.
    Tier0ContractCount,
}

impl EvictionObservationReason {
    pub const COUNT: usize = 6;

    #[inline]
    pub const fn from_axis(axis: ResourceAxis) -> Self {
        match axis {
            ResourceAxis::DiskBytes => Self::DiskBytes,
            ResourceAxis::ResidentMemBytes => Self::ResidentMemBytes,
            ResourceAxis::UpdateCpuMicrosPerSec => Self::UpdateCpuMicrosPerSec,
            ResourceAxis::FanoutBandwidthBytesPerSec => Self::FanoutBandwidthBytesPerSec,
            ResourceAxis::UpdateMsgRatePerSec => Self::UpdateMsgRatePerSec,
            ResourceAxis::Tier0ContractCount => Self::Tier0ContractCount,
        }
    }

    #[inline]
    pub const fn index(self) -> usize {
        match self {
            Self::DiskBytes => 0,
            Self::ResidentMemBytes => 1,
            Self::UpdateCpuMicrosPerSec => 2,
            Self::FanoutBandwidthBytesPerSec => 3,
            Self::UpdateMsgRatePerSec => 4,
            Self::Tier0ContractCount => 5,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DiskBytes => "disk_bytes",
            Self::ResidentMemBytes => "resident_mem_bytes",
            Self::UpdateCpuMicrosPerSec => "update_cpu_us_s",
            Self::FanoutBandwidthBytesPerSec => "fanout_bw_bytes_s",
            Self::UpdateMsgRatePerSec => "update_msgs_s",
            Self::Tier0ContractCount => "tier0_contract_count",
        }
    }
}

/// Bounded, privacy-conscious record of a single hosted-contract eviction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EvictionObservation {
    /// First 4 bytes of the contract instance ID (avoids logging full keys).
    pub key_prefix: [u8; 4],
    /// Ring distance from this node to the contract key, if own location was known.
    pub ring_distance: Option<f64>,
    /// Primary reason the eviction fired.
    pub reason: EvictionObservationReason,
    /// State size in bytes at eviction time.
    pub size_bytes: u64,
    /// Residency age in seconds since insertion in this run.
    pub age_secs: u64,
    /// Total read count observed over residency.
    pub read_count: u32,
    /// Local client + delegate read count observed over residency.
    pub client_read_count: u32,
    /// Forwarded transit GET read count observed over residency.
    pub transit_read_count: u32,
    /// Local client subscriptions at eviction time (saturated to `u16::MAX`).
    pub local_subs: u16,
    /// Downstream peer subscribers at eviction time (saturated to `u16::MAX`).
    pub downstream_subs: u16,
}

impl EvictionObservation {
    /// Extract a 4-byte prefix from a `ContractKey` for bounded local correlation.
    #[inline]
    pub fn key_prefix(key: &ContractKey) -> [u8; 4] {
        let bytes = key.id().as_bytes();
        [bytes[0], bytes[1], bytes[2], bytes[3]]
    }
}

/// Classification of a forwarded GET outcome observed at the GET relay boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardedGetOutcome {
    /// A downstream peer returned valid state (`InlineFound` or `Streaming`).
    Found,
    /// All tried hops answered `NotFound` or routing exhausted without state.
    NotFound,
    /// Forwarding timed out waiting for a downstream reply.
    Timeout,
    /// Forwarding failed due to transport / channel / disconnect error.
    SendFailure,
    /// Downstream returned a mismatched key or malformed reply.
    WrongReply,
}

/// Bounded record of a single forwarded GET outcome at the relay boundary.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ForwardedGetObservation {
    /// Ring distance from this node to the requested contract key.
    pub ring_distance: f64,
    /// Whether this node already hosted the contract before forwarding.
    pub was_hosted: bool,
    /// Outcome of forwarding the GET.
    pub outcome: ForwardedGetOutcome,
}

/// Per-distance-bucket aggregate counters for forwarded GET outcomes.
///
/// Tracks only `!was_hosted` forwards by default in [`HostingObservations`] so
/// the empirical ratio `found / total` directly estimates `P(success | !hosted, d)`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DistanceBucketStats {
    /// Forwards that returned valid contract state.
    pub found: u64,
    /// Forwards that returned `NotFound` or exhausted downstream peers.
    pub not_found: u64,
    /// Forwards that timed out waiting for a downstream reply or stream claim.
    pub timeout: u64,
    /// Forwards that failed due to transport, disconnect, or stream assembly error.
    pub send_failure: u64,
    /// Forwards that returned a mismatched key or malformed/stateless reply.
    pub wrong_reply: u64,
}

impl DistanceBucketStats {
    #[inline]
    pub fn record(&mut self, outcome: ForwardedGetOutcome) {
        match outcome {
            ForwardedGetOutcome::Found => self.found = self.found.saturating_add(1),
            ForwardedGetOutcome::NotFound => self.not_found = self.not_found.saturating_add(1),
            ForwardedGetOutcome::Timeout => self.timeout = self.timeout.saturating_add(1),
            ForwardedGetOutcome::SendFailure => {
                self.send_failure = self.send_failure.saturating_add(1);
            }
            ForwardedGetOutcome::WrongReply => {
                self.wrong_reply = self.wrong_reply.saturating_add(1);
            }
        }
    }

    #[inline]
    pub const fn total(self) -> u64 {
        self.found
            .saturating_add(self.not_found)
            .saturating_add(self.timeout)
            .saturating_add(self.send_failure)
            .saturating_add(self.wrong_reply)
    }
}

/// Point-in-time snapshot of [`HostingObservations`].
#[derive(Debug, Clone, PartialEq)]
pub struct HostingObservationSnapshot {
    pub recent_evictions: Vec<EvictionObservation>,
    pub recent_forwarded_gets: Vec<ForwardedGetObservation>,
    pub unhosted_forwarded_get_buckets: [DistanceBucketStats; DISTANCE_BUCKET_COUNT],
    pub evictions_by_reason: [u64; EvictionObservationReason::COUNT],
    pub offer_declined_total: u64,
}

/// Bounded in-memory collector for hosting eviction and forwarding observations.
#[derive(Debug, Default)]
pub struct HostingObservations {
    recent_evictions: VecDeque<EvictionObservation>,
    recent_forwarded_gets: VecDeque<ForwardedGetObservation>,
    unhosted_forwarded_get_buckets: [DistanceBucketStats; DISTANCE_BUCKET_COUNT],
    evictions_by_reason: [u64; EvictionObservationReason::COUNT],
    offer_declined_total: u64,
}

impl HostingObservations {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a per-contract eviction observation in the bounded ring buffer.
    pub fn record_eviction(&mut self, obs: EvictionObservation) {
        self.evictions_by_reason[obs.reason.index()] =
            self.evictions_by_reason[obs.reason.index()].saturating_add(1);
        if self.recent_evictions.len() >= MAX_EVICTION_OBSERVATIONS {
            self.recent_evictions.pop_front();
        }
        self.recent_evictions.push_back(obs);
    }

    /// Record a forwarded GET outcome observed at the GET relay boundary.
    pub fn record_forwarded_get(&mut self, obs: ForwardedGetObservation) {
        if !obs.was_hosted {
            let bucket = distance_bucket(obs.ring_distance);
            self.unhosted_forwarded_get_buckets[bucket].record(obs.outcome);
        }
        if self.recent_forwarded_gets.len() >= MAX_FORWARDED_GET_OBSERVATIONS {
            self.recent_forwarded_gets.pop_front();
        }
        self.recent_forwarded_gets.push_back(obs);
    }

    /// Count a transit offer or a peer's demand that was declined for room.
    #[inline]
    pub fn record_offer_declined(&mut self) {
        self.offer_declined_total = self.offer_declined_total.saturating_add(1);
    }

    /// Current monotonic count of [`Self::record_offer_declined`] (O(1), no clones).
    #[inline]
    pub fn offer_declined_total(&self) -> u64 {
        self.offer_declined_total
    }

    /// Snapshot current aggregates and bounded recent event buffers.
    pub fn snapshot(&self) -> HostingObservationSnapshot {
        HostingObservationSnapshot {
            recent_evictions: self.recent_evictions.iter().copied().collect(),
            recent_forwarded_gets: self.recent_forwarded_gets.iter().copied().collect(),
            unhosted_forwarded_get_buckets: self.unhosted_forwarded_get_buckets,
            evictions_by_reason: self.evictions_by_reason,
            offer_declined_total: self.offer_declined_total,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eviction_ring_buffer_is_bounded_and_preserves_counts() {
        let mut obs = HostingObservations::new();
        for i in 0..(MAX_EVICTION_OBSERVATIONS + 25) {
            obs.record_eviction(EvictionObservation {
                key_prefix: [(i & 0xff) as u8, 0, 0, 0],
                ring_distance: Some(0.05),
                reason: EvictionObservationReason::DiskBytes,
                size_bytes: 1024,
                age_secs: i as u64,
                read_count: 1,
                client_read_count: 0,
                transit_read_count: 1,
                local_subs: 0,
                downstream_subs: 0,
            });
        }
        let snap = obs.snapshot();
        assert_eq!(snap.recent_evictions.len(), MAX_EVICTION_OBSERVATIONS);
        assert_eq!(
            snap.recent_evictions.first().unwrap().age_secs,
            25,
            "oldest entries beyond cap must be dropped FIFO"
        );
        assert_eq!(
            snap.evictions_by_reason[EvictionObservationReason::DiskBytes.index()],
            (MAX_EVICTION_OBSERVATIONS + 25) as u64
        );
    }

    #[test]
    fn forwarded_get_buckets_only_count_unhosted_forwards() {
        let mut obs = HostingObservations::new();
        // Unhosted near-key Found -> bucket 0 (<= 0.005).
        obs.record_forwarded_get(ForwardedGetObservation {
            ring_distance: 0.003,
            was_hosted: false,
            outcome: ForwardedGetOutcome::Found,
        });
        // Unhosted near-key NotFound -> bucket 0.
        obs.record_forwarded_get(ForwardedGetObservation {
            ring_distance: 0.004,
            was_hosted: false,
            outcome: ForwardedGetOutcome::NotFound,
        });
        // Hosted forward must NOT pollute unhosted P(success | !hosted, d) buckets.
        obs.record_forwarded_get(ForwardedGetObservation {
            ring_distance: 0.002,
            was_hosted: true,
            outcome: ForwardedGetOutcome::Timeout,
        });
        // Far-key Timeout -> last bucket (<= 0.5).
        obs.record_forwarded_get(ForwardedGetObservation {
            ring_distance: 0.45,
            was_hosted: false,
            outcome: ForwardedGetOutcome::Timeout,
        });

        let snap = obs.snapshot();
        assert_eq!(snap.recent_forwarded_gets.len(), 4);
        assert_eq!(snap.unhosted_forwarded_get_buckets[0].found, 1);
        assert_eq!(snap.unhosted_forwarded_get_buckets[0].not_found, 1);
        assert_eq!(snap.unhosted_forwarded_get_buckets[0].timeout, 0);
        assert_eq!(snap.unhosted_forwarded_get_buckets[0].total(), 2);
        assert_eq!(
            snap.unhosted_forwarded_get_buckets[DISTANCE_BUCKET_COUNT - 1].timeout,
            1
        );
    }

    #[test]
    fn forwarded_get_ring_buffer_is_bounded() {
        let mut obs = HostingObservations::new();
        for _ in 0..(MAX_FORWARDED_GET_OBSERVATIONS + 10) {
            obs.record_forwarded_get(ForwardedGetObservation {
                ring_distance: 0.1,
                was_hosted: false,
                outcome: ForwardedGetOutcome::Found,
            });
        }
        let snap = obs.snapshot();
        assert_eq!(
            snap.recent_forwarded_gets.len(),
            MAX_FORWARDED_GET_OBSERVATIONS
        );
        assert_eq!(
            snap.unhosted_forwarded_get_buckets[distance_bucket(0.1)].found,
            (MAX_FORWARDED_GET_OBSERVATIONS + 10) as u64
        );
    }

    #[test]
    fn distance_bucket_handles_boundaries_and_non_finite_values() {
        assert_eq!(distance_bucket(0.0), 0);
        assert_eq!(distance_bucket(0.005), 0);
        assert_eq!(distance_bucket(0.005_000_1), 1);
        assert_eq!(distance_bucket(0.5), DISTANCE_BUCKET_COUNT - 1);
        assert_eq!(distance_bucket(-0.1), 0);
        assert_eq!(distance_bucket(0.9), DISTANCE_BUCKET_COUNT - 1);
        assert_eq!(distance_bucket(f64::NAN), DISTANCE_BUCKET_COUNT - 1);
        assert_eq!(distance_bucket(f64::INFINITY), DISTANCE_BUCKET_COUNT - 1);
        assert_eq!(
            distance_bucket(f64::NEG_INFINITY),
            DISTANCE_BUCKET_COUNT - 1
        );
    }
}
