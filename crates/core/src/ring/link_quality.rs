//! Per-peer packet loss, measured on this node's QUIC paths, for routing and
//! connection management.
//!
//! Some paths lose packets at a rate that does not depend on how fast we send
//! (a peer on bad wifi). Cubic's throughput falls with the square root of the
//! loss rate or faster, so a 5 MB transfer over a path losing 2% takes a
//! minute or more where a clean path takes seconds. The router prices a
//! candidate by transfer speed only once timed transfers have taught it, and
//! most nodes have no such samples (#6643). The path's own loss counters exist
//! from its first packets, so this module turns them into a per-peer estimate
//! the router can price (`Router::loss_cost`, via [`excess_transfer_time`]
//! and [`loss_limited_throughput`]) and the topology
//! manager can prefer as a drop victim ([`LinkQuality::persistently_lossy`]).
//!
//! # Source
//!
//! Every QUIC path reports the change in quinn's `PathStats` (packets sent and
//! declared lost, and the smoothed round-trip time) on its 2 s watch tick
//! (`transport::quic::recycle::PathReport`). Loss is what WE sent and the peer
//! did not acknowledge, so it measures the path toward the peer; a peer whose
//! own access link is bad loses in both directions, and the receive side has no
//! loss count of its own. Legacy UDP data paths are not measured.
//!
//! The table is keyed by the path's remote address, the address the ring
//! knows the peer by (`PeerKeyLocation::socket_addr`, which is the transport's
//! remote address, so a peer behind NAT is keyed by its observed public
//! address on both sides). Two peers sharing one public address and port
//! cannot both be connected, so they share one estimate only in turn.
//!
//! # Loss our own sending caused
//!
//! Cubic filling a thin bottleneck (a slow downlink at the peer) also makes
//! quinn declare packets lost, and that loss depends on how fast we send: the
//! peer's transfer speed is the right signal for it, not this table. quinn
//! raises `congestion_events` for every batch of ack-eliciting loss, random or
//! not, so that count cannot tell the two apart. A queue can: loss from
//! filling a bottleneck comes after the bottleneck's buffer has filled, which
//! raises the round trip, while random loss on a path that is not full leaves
//! it near its minimum. A tick that lost packets while the smoothed round trip
//! stood at [`QUEUE_RTT_MULTIPLE`] times the path's recent minimum or more is
//! left out of the estimate (neither its sent nor its lost packets count) and
//! counted in [`LossDecisionCounters::queue_loss_ticks_excluded`]. A
//! bottleneck with almost no buffer builds no queue and is not caught; its
//! loss is priced, which the transfer speed then corrects (`Router::loss_cost`
//! never charges a learned speed twice).
//!
//! # Estimator
//!
//! A Beta posterior over the loss probability: a prior worth
//! [`PRIOR_PACKETS`] packets at [`NEUTRAL_LOSS`], plus the path's sent and lost
//! packets, each weighted by `0.5^(age / HALF_LIFE)`. So:
//! - a peer starts neutral, and a handful of packets moves it little (one loss
//!   in ten packets reads as about 0.39%, not 10%);
//! - a steady 2% over a few thousand packets reads close to 2%;
//! - with no new packets the evidence fades and the estimate returns to
//!   neutral, so a peer whose wifi recovered is forgiven within the hour.
//!
//! The decay runs on the time the transport reports (the simulation's virtual
//! time in simulations), applied when a sample arrives; a disconnected peer's
//! estimate is kept, frozen, until it reconnects and reports again, so a lossy
//! peer that reconnects does not start clean.
//!
//! # Common mode
//!
//! If this node's own access link is bad, every path loses. Routing around
//! every peer is impossible, and replacing connections would only churn. Both
//! consumers therefore judge a peer against the node's own baseline, the
//! median loss over its measured links ([`LossView::baseline`]), and the
//! topology manager does nothing when most measured links are lossy
//! ([`LossView::common_mode`]).

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dashmap::DashMap;

/// The loss a peer is assumed to have before any packet is measured, and the
/// value an estimate returns to as its evidence fades. A clean wired path loses
/// close to nothing; 0.2% leaves room for the occasional spurious loss quinn
/// declares on a reordered packet without calling the path lossy.
pub(crate) const NEUTRAL_LOSS: f64 = 0.002;

/// The prior's weight, in packets. One loss in a burst of ten packets moves the
/// estimate from 0.2% to about 0.4%; a steady 2% over 2,000 packets reads as
/// about 1.4%, and over 10,000 as about 1.8%. A 2 s tick of a busy data path
/// sends hundreds to thousands of packets, so a lossy transfer is visible
/// within seconds; a control-only path sends a few a tick and takes minutes.
pub(crate) const PRIOR_PACKETS: f64 = 500.0;

/// How fast old evidence fades. Long enough that the reload a user tries a
/// minute after a slow GET still sees the loss (the #6643 traced case reloaded
/// 54 s later through the same lossy peer); short enough that a peer whose
/// link recovered is back near neutral within an hour.
pub(crate) const HALF_LIFE: Duration = Duration::from_secs(15 * 60);

/// A peer is judged lossy for connection management at or above this
/// estimate, and judged recovered below [`LOSSY_EXIT`] (hysteresis, so a peer
/// near the line does not flip each tick). At 1% and a 100 ms round trip,
/// Cubic's loss-limited throughput (RFC 8312 Reno-friendly region,
/// [`loss_limited_throughput`]) is about 147 KB/s, so a 5 MB GET takes over
/// 30 s; the field's lossy peer (#6183) measured 1.2-1.3%.
pub(crate) const LOSSY_ENTER: f64 = 0.01;

/// See [`LOSSY_ENTER`].
pub(crate) const LOSSY_EXIT: f64 = 0.006;

/// A peer must also lose at least this multiple of the node's own baseline
/// (the median over its links) to be judged lossy, so a node whose every link
/// loses about the same judges none of them. The router charges only loss
/// above the same multiple (`Router::loss_cost`): below it a reading is within
/// the noise a clean path shows (quinn declares a reordered packet lost, so a
/// clean path can read 0.3-0.5% for a while), and pricing it would reorder
/// routing on noise.
pub(crate) const LOSSY_BASELINE_MULTIPLE: f64 = 2.0;

/// How much (decayed) evidence a lossy verdict needs, in packets sent: with
/// fewer, the estimate is mostly prior and says little either way. The router
/// prices loss only past the same amount ([`LinkQuality::priced`]).
pub(crate) const MIN_EVIDENCE_PACKETS: f64 = 1_000.0;

/// How long a peer must stay lossy before connection management acts on it,
/// in the transport's clock, counting only time the path was reporting (see
/// [`MAX_COUNTED_GAP`]). Routing prices loss at once; dropping a connection is
/// costlier to undo, so it waits for the loss to persist past a single bad
/// transfer or a burst of interference.
pub(crate) const PERSISTENCE: Duration = Duration::from_secs(10 * 60);

/// The most time one sample adds to how long a peer has been lossy. A
/// connected path reports every 2 s; a longer gap is the peer being
/// disconnected, and a peer that reconnects after an hour has been observed
/// lossy for the time it was connected, not for the hour.
pub(crate) const MAX_COUNTED_GAP: Duration = Duration::from_secs(10);

/// The windows a lossy peer must have lost packets in, see
/// [`MIN_LOSSY_INTERVALS`].
pub(crate) const LOSSY_INTERVAL: Duration = Duration::from_secs(2 * 60);

/// Distinct [`LOSSY_INTERVAL`] windows in which a lossy peer must have had a
/// tick losing at least [`LOSSY_EXIT`] of its packets before connection
/// management acts on it. One stall that declares many packets lost at once
/// lifts the estimate for half an hour as it decays; without this it would
/// pass [`PERSISTENCE`] with no further loss.
pub(crate) const MIN_LOSSY_INTERVALS: u32 = 3;

/// A tick that lost packets while the smoothed round trip was at least this
/// multiple of the path's recent minimum (plus [`QUEUE_RTT_MARGIN`]) is taken
/// as loss our own sending caused by filling a bottleneck queue, and left out
/// (module docs, "Loss our own sending caused").
pub(crate) const QUEUE_RTT_MULTIPLE: f64 = 1.5;

/// Added to the queue threshold so a few milliseconds of jitter on a short
/// path does not read as a queue.
pub(crate) const QUEUE_RTT_MARGIN: Duration = Duration::from_millis(5);

/// How long a path's minimum round trip is kept before it is taken afresh
/// from the current one, so a route change that raises the base round trip
/// does not make every later tick look queued.
pub(crate) const MIN_RTT_WINDOW: Duration = Duration::from_secs(5 * 60);

/// When at least this share of measured links is lossy, the loss is taken to
/// be this node's own access link, and connection management acts on none.
pub(crate) const COMMON_MODE_SHARE: f64 = 0.5;

/// Measured links needed before [`LossView::common_mode`] or the baseline are
/// judged from them; with fewer, the baseline is [`NEUTRAL_LOSS`] and the node
/// is treated as common-mode lossy whenever any measured link is lossy, so a
/// node with two links never drops one for loss.
///
/// A fixed statistical minimum, not derived from `min_connections` or
/// `max_connections`: it is the fewest links whose median says anything about
/// this node's own access link (with three, one lossy link is a third of
/// them), which does not change with how many links the node may have. A node
/// configured with fewer than four busy links therefore never replaces a link
/// for loss; routing still prices it.
pub(crate) const MIN_LINKS_FOR_BASELINE: usize = 4;

/// The most peers tracked. Connections are bounded by `max_connections` (64 by
/// default, 200 on gateways); the rest are peers recently disconnected, kept so
/// a lossy peer that reconnects is not taken as clean. Past the cap the entries
/// longest without a sample are dropped, a batch at a time.
const MAX_TRACKED_PEERS: usize = 1024;

/// Entries dropped together when the table is full.
const EVICT_BATCH: usize = MAX_TRACKED_PEERS / 16;

/// TCP-style segment payload used by the throughput model. quinn's datagrams
/// are 1200 bytes (MTU discovery is off, `transport::quic::config`).
const SEGMENT_BYTES: f64 = 1200.0;

/// Cubic's constant C and multiplicative decrease beta (RFC 8312 section 4.1;
/// quinn's Cubic uses the same).
const CUBIC_C: f64 = 0.4;
const CUBIC_BETA: f64 = 0.7;

/// Packet loss a single peer's path showed, as the router and topology read it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct PeerLoss {
    /// Posterior mean loss probability.
    pub loss: f64,
    /// Decayed packets sent behind the estimate.
    pub evidence: f64,
    /// Smoothed round-trip time quinn last reported for the path.
    pub rtt: Duration,
    /// Whether the peer is currently over the lossy line (with hysteresis,
    /// before the baseline check), and since when in the transport's clock.
    pub lossy_since_nanos: Option<u64>,
    /// How long the peer has been observed lossy since then: time between
    /// samples, each gap counted up to [`MAX_COUNTED_GAP`], so time spent
    /// disconnected does not count.
    pub lossy_observed: Duration,
    /// Distinct [`LOSSY_INTERVAL`] windows since then with a tick that lost
    /// at least [`LOSSY_EXIT`] of its packets.
    pub lossy_intervals: u32,
    /// When the last sample arrived, in the transport's clock.
    pub updated_nanos: u64,
}

#[derive(Debug, Clone, Copy)]
struct Entry {
    sent: f64,
    lost: f64,
    rtt: Duration,
    /// The least smoothed round trip seen since `min_rtt_at_nanos`; zero
    /// before the first.
    min_rtt: Duration,
    min_rtt_at_nanos: u64,
    lossy_since_nanos: Option<u64>,
    lossy_observed_nanos: u64,
    lossy_intervals: u32,
    last_lossy_interval: Option<u64>,
    updated_nanos: u64,
}

impl Entry {
    fn posterior(&self) -> f64 {
        (PRIOR_PACKETS * NEUTRAL_LOSS + self.lost) / (PRIOR_PACKETS + self.sent)
    }

    fn view(&self) -> PeerLoss {
        PeerLoss {
            loss: self.posterior(),
            evidence: self.sent,
            rtt: self.rtt,
            lossy_since_nanos: self.lossy_since_nanos,
            lossy_observed: Duration::from_nanos(self.lossy_observed_nanos),
            lossy_intervals: self.lossy_intervals,
            updated_nanos: self.updated_nanos,
        }
    }

    /// Whether a tick that lost packets at round trip `rtt` looks like loss
    /// from filling a queue: the round trip well above the path's minimum.
    fn queued(&self, rtt: Duration) -> bool {
        !rtt.is_zero()
            && !self.min_rtt.is_zero()
            && rtt.as_secs_f64()
                >= self.min_rtt.as_secs_f64() * QUEUE_RTT_MULTIPLE + QUEUE_RTT_MARGIN.as_secs_f64()
    }

    fn note_rtt(&mut self, rtt: Duration, now_nanos: u64) {
        if rtt.is_zero() {
            return;
        }
        let expired =
            now_nanos.saturating_sub(self.min_rtt_at_nanos) > MIN_RTT_WINDOW.as_nanos() as u64;
        if self.min_rtt.is_zero() || rtt <= self.min_rtt || expired {
            self.min_rtt = rtt;
            self.min_rtt_at_nanos = now_nanos;
        }
    }

    fn count_lossy_interval(&mut self, now_nanos: u64) {
        let interval = now_nanos / LOSSY_INTERVAL.as_nanos() as u64;
        if self.last_lossy_interval != Some(interval) {
            self.last_lossy_interval = Some(interval);
            self.lossy_intervals = self.lossy_intervals.saturating_add(1);
        }
    }
}

/// Counts of what connection management did with loss, recorded where each
/// decision is made.
#[derive(Debug, Default)]
pub(crate) struct LossDecisionCounters {
    /// Connections chosen as the victim of a drop or swap because they were
    /// persistently lossy.
    pub lossy_victims: AtomicU64,
    /// Loss-driven replacements started (a swap whose only reason was loss).
    pub loss_swaps: AtomicU64,
    /// Loss-only replacements that would have started but were held because
    /// most links were lossy (this node's own link). Counted in topology,
    /// where the replacement is decided, once per maintenance tick it holds.
    pub common_mode_holds: AtomicU64,
    /// Path ticks whose loss was left out of the estimate because it looked
    /// like our own sending filling a queue (module docs).
    pub queue_loss_ticks_excluded: AtomicU64,
}

/// The per-node table of per-peer loss estimates. One per node, shared by the
/// transport (writer) and the ring (readers).
#[derive(Debug)]
pub(crate) struct LinkQuality {
    peers: DashMap<SocketAddr, Entry>,
    pub(crate) decisions: LossDecisionCounters,
}

impl LinkQuality {
    pub(crate) fn new() -> Self {
        Self {
            peers: crate::util::compact_dashmap::compact_dashmap(),
            decisions: LossDecisionCounters::default(),
        }
    }

    /// Record one tick of a path to `remote`: `sent` and `lost` packets since
    /// the last report, the path's smoothed round-trip time, at `now_nanos` on
    /// the transport's clock.
    pub(crate) fn record(
        &self,
        remote: SocketAddr,
        sent: u64,
        lost: u64,
        rtt: Duration,
        now_nanos: u64,
    ) {
        if !self.peers.contains_key(&remote) && self.peers.len() >= MAX_TRACKED_PEERS {
            self.evict_oldest();
        }
        let mut entry = self.peers.entry(remote).or_insert(Entry {
            sent: 0.0,
            lost: 0.0,
            rtt,
            min_rtt: Duration::ZERO,
            min_rtt_at_nanos: now_nanos,
            lossy_since_nanos: None,
            lossy_observed_nanos: 0,
            lossy_intervals: 0,
            last_lossy_interval: None,
            updated_nanos: now_nanos,
        });
        let entry = entry.value_mut();
        // A sample older than the last one (the final report of a path, stamped
        // with its last tick) neither decays nor adds observed time.
        let elapsed = now_nanos.saturating_sub(entry.updated_nanos);
        let keep = decay_factor(elapsed);
        let queued = lost > 0 && entry.queued(rtt);
        entry.note_rtt(rtt, now_nanos);
        let (sent, lost) = if queued {
            self.decisions
                .queue_loss_ticks_excluded
                .fetch_add(1, Ordering::Relaxed);
            (0, 0)
        } else {
            (sent, lost)
        };
        entry.sent = entry.sent * keep + sent as f64;
        // quinn never takes a lost packet back, and a packet declared lost was
        // sent: a delta with more lost than sent is a declaration of packets
        // sent in an earlier tick, still counted (the sent side already had
        // them).
        entry.lost = entry.lost * keep + lost as f64;
        if entry.lost > entry.sent {
            entry.lost = entry.sent;
        }
        if !rtt.is_zero() {
            entry.rtt = rtt;
        }
        entry.updated_nanos = entry.updated_nanos.max(now_nanos);
        let tick_lossy = lost > 0 && lost as f64 >= LOSSY_EXIT * sent as f64;
        let loss = entry.posterior();
        match entry.lossy_since_nanos {
            Some(_) if loss >= LOSSY_EXIT => {
                entry.lossy_observed_nanos = entry
                    .lossy_observed_nanos
                    .saturating_add(elapsed.min(MAX_COUNTED_GAP.as_nanos() as u64));
                if tick_lossy {
                    entry.count_lossy_interval(now_nanos);
                }
            }
            Some(_) => {
                entry.lossy_since_nanos = None;
                entry.lossy_observed_nanos = 0;
                entry.lossy_intervals = 0;
                entry.last_lossy_interval = None;
            }
            None if loss >= LOSSY_ENTER && entry.sent >= MIN_EVIDENCE_PACKETS => {
                entry.lossy_since_nanos = Some(now_nanos);
                entry.lossy_observed_nanos = 0;
                entry.lossy_intervals = 0;
                entry.last_lossy_interval = None;
                if tick_lossy {
                    entry.count_lossy_interval(now_nanos);
                }
            }
            None => {}
        }
    }

    fn evict_oldest(&self) {
        let mut ages: Vec<(u64, SocketAddr)> = self
            .peers
            .iter()
            .map(|entry| (entry.value().updated_nanos, *entry.key()))
            .collect();
        ages.sort_unstable_by_key(|(updated, _)| *updated);
        for (_, addr) in ages.into_iter().take(EVICT_BATCH) {
            self.peers.remove(&addr);
        }
    }

    /// The estimate for `peer`, if any packet to it was measured.
    pub(crate) fn peer(&self, peer: &SocketAddr) -> Option<PeerLoss> {
        self.peers.get(peer).map(|entry| entry.view())
    }

    /// The estimate the router prices: only with at least
    /// [`MIN_EVIDENCE_PACKETS`] behind it, the same bar the lossy verdict
    /// uses, so a thin sample never reorders routing.
    pub(crate) fn priced(&self, peer: &SocketAddr) -> Option<PeerLoss> {
        let bar = priced_evidence_bar();
        self.peer(peer).filter(|loss| loss.evidence >= bar)
    }

    /// The node's view over `links`, its current connections: each measured
    /// link's estimate, the baseline, and which links are persistently lossy.
    pub(crate) fn view<'a>(&self, links: impl IntoIterator<Item = &'a SocketAddr>) -> LossView {
        let measured: Vec<(SocketAddr, PeerLoss)> = links
            .into_iter()
            .filter_map(|addr| self.peer(addr).map(|loss| (*addr, loss)))
            .filter(|(_, loss)| loss.evidence >= MIN_EVIDENCE_PACKETS)
            .collect();
        LossView::from_measured(measured)
    }

    /// Put `view` and the decision counters into a router snapshot.
    pub(crate) fn fill_snapshot(
        &self,
        view: &LossView,
        snapshot: &mut crate::router::RouterSnapshotInfo,
    ) {
        let ppm = |p: f64| (p * 1_000_000.0).round() as u64;
        let mut bands = [0u64; 5];
        for (_, loss) in &view.measured {
            let band = match loss.loss {
                p if p < 0.005 => 0,
                p if p < 0.01 => 1,
                p if p < 0.02 => 2,
                p if p < 0.05 => 3,
                _ => 4,
            };
            bands[band] += 1;
        }
        snapshot.link_loss_measured_links = Some(view.measured.len() as u64);
        snapshot.link_loss_baseline_ppm = Some(ppm(view.baseline));
        snapshot.link_loss_max_ppm = Some(view.max_loss().map_or(0, ppm));
        snapshot.link_loss_links_lt_0_5pct = Some(bands[0]);
        snapshot.link_loss_links_0_5_1pct = Some(bands[1]);
        snapshot.link_loss_links_1_2pct = Some(bands[2]);
        snapshot.link_loss_links_2_5pct = Some(bands[3]);
        snapshot.link_loss_links_ge_5pct = Some(bands[4]);
        snapshot.link_loss_lossy_links = Some(view.lossy.len() as u64);
        snapshot.link_loss_persistently_lossy_links = Some(view.persistently_lossy().len() as u64);
        snapshot.link_loss_common_mode = Some(u64::from(view.common_mode));
        snapshot.link_loss_victims_total =
            Some(self.decisions.lossy_victims.load(Ordering::Relaxed));
        snapshot.link_loss_swaps_total = Some(self.decisions.loss_swaps.load(Ordering::Relaxed));
        snapshot.link_loss_common_mode_holds_total =
            Some(self.decisions.common_mode_holds.load(Ordering::Relaxed));
        snapshot.link_loss_queue_ticks_excluded_total = Some(
            self.decisions
                .queue_loss_ticks_excluded
                .load(Ordering::Relaxed),
        );
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.peers.len()
    }
}

/// The node's links as loss judges them at one moment.
#[derive(Debug, Clone, Default)]
pub(crate) struct LossView {
    /// Links with enough evidence to judge.
    pub measured: Vec<(SocketAddr, PeerLoss)>,
    /// The node's own baseline loss: the median over measured links, or
    /// [`NEUTRAL_LOSS`] with fewer than [`MIN_LINKS_FOR_BASELINE`], and never
    /// below it.
    pub baseline: f64,
    /// Links over the lossy line and at least [`LOSSY_BASELINE_MULTIPLE`] times
    /// the baseline, regardless of how long.
    pub lossy: Vec<SocketAddr>,
    /// Whether the loss looks like this node's own link: at least
    /// [`COMMON_MODE_SHARE`] of measured links are over the lossy line, or
    /// too few links are measured to tell and one is.
    pub common_mode: bool,
}

impl LossView {
    fn from_measured(measured: Vec<(SocketAddr, PeerLoss)>) -> Self {
        let baseline = if measured.len() >= MIN_LINKS_FOR_BASELINE {
            let mut losses: Vec<f64> = measured.iter().map(|(_, loss)| loss.loss).collect();
            losses.sort_by(f64::total_cmp);
            let mid = losses.len() / 2;
            let median = if losses.len() % 2 == 0 {
                (losses[mid - 1] + losses[mid]) / 2.0
            } else {
                losses[mid]
            };
            median.max(NEUTRAL_LOSS)
        } else {
            NEUTRAL_LOSS
        };
        let over_line = measured
            .iter()
            .filter(|(_, loss)| loss.lossy_since_nanos.is_some())
            .count();
        let common_mode = if measured.len() >= MIN_LINKS_FOR_BASELINE {
            over_line as f64 >= COMMON_MODE_SHARE * measured.len() as f64
        } else {
            over_line > 0
        };
        let lossy = measured
            .iter()
            .filter(|(_, loss)| {
                loss.lossy_since_nanos.is_some() && loss.loss >= LOSSY_BASELINE_MULTIPLE * baseline
            })
            .map(|(addr, _)| *addr)
            .collect();
        Self {
            measured,
            baseline,
            lossy,
            common_mode,
        }
    }

    /// The links connection management may act on for loss, worst first:
    /// observed lossy for at least [`PERSISTENCE`], with losses in at least
    /// [`MIN_LOSSY_INTERVALS`] distinct windows, and none at all in common
    /// mode.
    pub(crate) fn persistently_lossy(&self) -> Vec<SocketAddr> {
        if self.common_mode {
            return Vec::new();
        }
        self.persistent_candidates()
    }

    /// The links [`Self::persistently_lossy`] would name if the node were not
    /// in common mode, and only then: what common mode is holding back.
    pub(crate) fn withheld(&self) -> Vec<SocketAddr> {
        if self.common_mode {
            self.persistent_candidates()
        } else {
            Vec::new()
        }
    }

    fn persistent_candidates(&self) -> Vec<SocketAddr> {
        let mut candidates: Vec<&(SocketAddr, PeerLoss)> = self
            .measured
            .iter()
            .filter(|(addr, loss)| {
                self.lossy.contains(addr)
                    && loss.lossy_observed >= PERSISTENCE
                    && loss.lossy_intervals >= MIN_LOSSY_INTERVALS
            })
            .collect();
        candidates.sort_by(|(_, a), (_, b)| b.loss.total_cmp(&a.loss));
        candidates.into_iter().map(|(addr, _)| *addr).collect()
    }

    /// The largest loss over measured links, for telemetry.
    pub(crate) fn max_loss(&self) -> Option<f64> {
        self.measured
            .iter()
            .map(|(_, loss)| loss.loss)
            .max_by(f64::total_cmp)
    }
}

/// Whether measured loss acts on routing and connection management: the
/// router's [`Router::loss_cost`](crate::router::Router) and topology's lossy
/// victims and replacements. Always true in production; a test can switch it
/// off ([`disable_loss_pricing`]) to run the same network without them. The
/// table is filled either way, so a test can still read what was measured.
pub(crate) fn loss_pricing_enabled() -> bool {
    #[cfg(test)]
    {
        if TEST_LOSS_PRICING_OFF.with(|cell| cell.get()) {
            return false;
        }
    }
    true
}

// Test-only override for `loss_pricing_enabled`. Thread-local, so parallel
// tests in one process cannot see each other's setting; it reaches every node
// of a turmoil simulation because turmoil runs them on the calling thread (see
// `router::loss_sim_e2e_tests`, which checks that it did).
#[cfg(test)]
thread_local! {
    static TEST_LOSS_PRICING_OFF: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Switch loss pricing off on this thread until the guard drops.
#[cfg(test)]
pub(crate) fn disable_loss_pricing() -> LossPricingGuard {
    let previous = TEST_LOSS_PRICING_OFF.with(|cell| cell.replace(true));
    LossPricingGuard { previous }
}

#[cfg(test)]
pub(crate) struct LossPricingGuard {
    previous: bool,
}

#[cfg(test)]
impl Drop for LossPricingGuard {
    fn drop(&mut self) {
        TEST_LOSS_PRICING_OFF.with(|cell| cell.set(self.previous));
    }
}

/// The evidence [`LinkQuality::priced`] requires: [`MIN_EVIDENCE_PACKETS`],
/// except under a test override ([`lower_priced_evidence`]).
fn priced_evidence_bar() -> f64 {
    #[cfg(all(test, feature = "simulation_tests"))]
    {
        if let Some(bar) = TEST_PRICED_EVIDENCE.with(|cell| cell.get()) {
            return bar;
        }
    }
    MIN_EVIDENCE_PACKETS
}

// Test-only override of the router's evidence bar, thread-local like
// `TEST_LOSS_PRICING_OFF`. A CI-sized simulation sends a few hundred packets
// down a link, never the 1000 the bar needs, so without this the router would
// price nothing there. The bar itself is pinned by
// `router::tests::a_thin_loss_sample_is_not_priced`. Compiled only with the
// simulation feature, where its one caller (`router::loss_sim_e2e_tests`) is.
#[cfg(all(test, feature = "simulation_tests"))]
thread_local! {
    static TEST_PRICED_EVIDENCE: std::cell::Cell<Option<f64>> = const { std::cell::Cell::new(None) };
}

/// Lower the evidence the router needs before it prices a peer's loss, on
/// this thread until the guard drops. Topology's view keeps
/// [`MIN_EVIDENCE_PACKETS`].
#[cfg(all(test, feature = "simulation_tests"))]
pub(crate) fn lower_priced_evidence(bar: f64) -> PricedEvidenceGuard {
    let previous = TEST_PRICED_EVIDENCE.with(|cell| cell.replace(Some(bar)));
    PricedEvidenceGuard { previous }
}

#[cfg(all(test, feature = "simulation_tests"))]
pub(crate) struct PricedEvidenceGuard {
    previous: Option<f64>,
}

#[cfg(all(test, feature = "simulation_tests"))]
impl Drop for PricedEvidenceGuard {
    fn drop(&mut self) {
        TEST_PRICED_EVIDENCE.with(|cell| cell.set(self.previous));
    }
}

fn decay_factor(elapsed_nanos: u64) -> f64 {
    let half_lives = elapsed_nanos as f64 / HALF_LIFE.as_nanos() as f64;
    0.5f64.powf(half_lives)
}

/// Cubic's long-run throughput, in bytes per second, on a path that loses a
/// share `loss` of its packets independently of the send rate, at round-trip
/// time `rtt`.
///
/// RFC 8312 section 5.1: Cubic's average window is the larger of its own,
/// `(C (3 + beta) / (4 (1 - beta)))^(1/4) * RTT^(3/4) / p^(3/4)` segments, and
/// the Reno-friendly window `sqrt(3 / (2 p))` segments; throughput is window
/// times segment size over the round trip. Below about 100 ms and 2% loss the
/// Reno-friendly window is the larger. At 2% and 100 ms this is about
/// 104 KB/s, so a 5 MB GET takes about 48 s (the #6643 traced GET through a 2%
/// peer took 88 s); at 5% about 66 KB/s, so 8 MiB takes over 2 minutes, as the
/// lab measured.
///
/// Returns `f64::INFINITY` for no loss (the model then sets no limit).
pub(crate) fn loss_limited_throughput(loss: f64, rtt: Duration) -> f64 {
    if loss <= 0.0 {
        return f64::INFINITY;
    }
    // The model's round trip has a floor: a sub-millisecond loopback RTT would
    // make every loss rate look free.
    let rtt = rtt.as_secs_f64().max(0.001);
    let cubic_coefficient = (CUBIC_C * (3.0 + CUBIC_BETA) / (4.0 * (1.0 - CUBIC_BETA))).powf(0.25);
    let cubic_window = cubic_coefficient * rtt.powf(0.75) / loss.powf(0.75);
    let reno_window = (3.0 / (2.0 * loss)).sqrt();
    cubic_window.max(reno_window) * SEGMENT_BYTES / rtt
}

/// The extra time, in seconds, a transfer of `bytes` takes over a path losing
/// `loss` compared with one losing `baseline`, both at `rtt`, under
/// [`loss_limited_throughput`]. Zero when `loss <= baseline`.
pub(crate) fn excess_transfer_time(bytes: f64, loss: f64, baseline: f64, rtt: Duration) -> f64 {
    if loss <= baseline || bytes <= 0.0 {
        return 0.0;
    }
    let at = |p: f64| bytes / loss_limited_throughput(p, rtt);
    (at(loss) - at(baseline)).max(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, 1], port))
    }

    const SEC: u64 = 1_000_000_000;

    #[test]
    fn an_unmeasured_peer_has_no_estimate_and_starts_neutral() {
        let quality = LinkQuality::new();
        assert!(quality.peer(&addr(1)).is_none());
        quality.record(addr(1), 0, 0, Duration::from_millis(50), 0);
        let loss = quality.peer(&addr(1)).unwrap();
        assert_eq!(loss.loss, NEUTRAL_LOSS);
        assert_eq!(loss.evidence, 0.0);
    }

    #[test]
    fn a_small_sample_moves_the_estimate_little() {
        let quality = LinkQuality::new();
        // One loss in ten packets: a raw 10%.
        quality.record(addr(1), 10, 1, Duration::from_millis(50), 0);
        let loss = quality.peer(&addr(1)).unwrap().loss;
        assert!(loss < 0.005, "one loss in ten read as {loss}");
        assert!(loss > NEUTRAL_LOSS);
    }

    #[test]
    fn a_steady_loss_rate_is_learned_from_enough_packets() {
        let quality = LinkQuality::new();
        // 2% over 10,000 packets, in 2 s ticks.
        for tick in 0..20u64 {
            quality.record(addr(1), 500, 10, Duration::from_millis(80), tick * 2 * SEC);
        }
        let loss = quality.peer(&addr(1)).unwrap().loss;
        assert!((0.017..0.02).contains(&loss), "2% read as {loss}");
    }

    #[test]
    fn evidence_fades_back_to_neutral() {
        let quality = LinkQuality::new();
        quality.record(addr(1), 10_000, 300, Duration::from_millis(80), 0);
        let lossy = quality.peer(&addr(1)).unwrap().loss;
        assert!(lossy > 0.025);
        // Four half-lives later, with an empty tick to apply the decay.
        let later = 4 * HALF_LIFE.as_nanos() as u64;
        quality.record(addr(1), 0, 0, Duration::ZERO, later);
        let faded = quality.peer(&addr(1)).unwrap();
        // The counts are a sixteenth of what they were, so the prior's 500
        // packets now hold the estimate down toward neutral.
        assert!(faded.evidence < 700.0, "{}", faded.evidence);
        assert!(
            faded.loss < 0.7 * lossy,
            "after 4 half-lives: {}",
            faded.loss
        );
        // The round-trip time is kept when a tick reports none.
        assert_eq!(faded.rtt, Duration::from_millis(80));
        // Ten more half-lives: essentially neutral.
        quality.record(addr(1), 0, 0, Duration::ZERO, later * 4);
        let gone = quality.peer(&addr(1)).unwrap().loss;
        assert!((gone - NEUTRAL_LOSS).abs() < 0.001, "{gone}");
    }

    #[test]
    fn lost_never_exceeds_sent() {
        let quality = LinkQuality::new();
        quality.record(addr(1), 0, 5, Duration::ZERO, 0);
        let loss = quality.peer(&addr(1)).unwrap();
        assert!(loss.loss <= 1.0);
        assert_eq!(loss.evidence, 0.0);
        assert_eq!(loss.loss, NEUTRAL_LOSS);
    }

    #[test]
    fn the_lossy_verdict_has_hysteresis() {
        let quality = LinkQuality::new();
        // 3% over 5,000 packets: lossy.
        quality.record(addr(1), 5_000, 150, Duration::ZERO, 0);
        let since = quality.peer(&addr(1)).unwrap().lossy_since_nanos;
        assert_eq!(since, Some(0));
        // Clean packets bring it between the exit and enter lines: still
        // lossy, since unchanged.
        quality.record(addr(1), 10_000, 0, Duration::ZERO, SEC);
        let loss = quality.peer(&addr(1)).unwrap();
        assert!(
            (LOSSY_EXIT..LOSSY_ENTER).contains(&loss.loss),
            "{}",
            loss.loss
        );
        assert_eq!(loss.lossy_since_nanos, Some(0));
        // Below the exit line: recovered.
        quality.record(addr(1), 20_000, 0, Duration::ZERO, 2 * SEC);
        assert_eq!(quality.peer(&addr(1)).unwrap().lossy_since_nanos, None);
        // Back over the exit line but under the enter line: not lossy again.
        quality.record(addr(1), 1_000, 15, Duration::ZERO, 3 * SEC);
        let loss = quality.peer(&addr(1)).unwrap();
        assert!(loss.loss < LOSSY_ENTER, "{}", loss.loss);
        assert_eq!(loss.lossy_since_nanos, None);
    }

    #[test]
    fn too_little_evidence_is_never_lossy() {
        let quality = LinkQuality::new();
        // 50% of 400 packets: the estimate is high, the evidence thin.
        quality.record(addr(1), 400, 200, Duration::ZERO, 0);
        let loss = quality.peer(&addr(1)).unwrap();
        assert!(loss.loss > LOSSY_ENTER);
        assert_eq!(loss.lossy_since_nanos, None);
        assert!(quality.view([&addr(1)]).measured.is_empty());
    }

    /// 2 s path ticks of 500 packets losing `per_mille`/1000, from `from` to
    /// `until` (nanoseconds) inclusive, at a steady 50 ms round trip.
    fn record_steady(
        quality: &LinkQuality,
        peer: SocketAddr,
        per_mille: u64,
        from: u64,
        until: u64,
    ) {
        let mut at = from;
        while at <= until {
            quality.record(peer, 500, per_mille / 2, Duration::from_millis(50), at);
            at += 2 * SEC;
        }
    }

    #[test]
    fn one_lossy_link_among_clean_ones_is_persistently_lossy_after_the_dwell() {
        let quality = LinkQuality::new();
        let links: Vec<SocketAddr> = (1..=6).map(addr).collect();
        let dwell = PERSISTENCE.as_nanos() as u64;
        for link in &links[1..] {
            record_steady(&quality, *link, 2, 0, dwell / 2);
        }
        record_steady(&quality, links[0], 30, 0, dwell / 2);
        let view = quality.view(&links);
        assert!(!view.common_mode);
        assert_eq!(view.lossy, vec![links[0]]);
        // Not yet long enough.
        assert!(view.persistently_lossy().is_empty());
        for link in &links[1..] {
            record_steady(&quality, *link, 2, dwell / 2 + 2 * SEC, dwell + 60 * SEC);
        }
        record_steady(
            &quality,
            links[0],
            30,
            dwell / 2 + 2 * SEC,
            dwell + 60 * SEC,
        );
        let view = quality.view(&links);
        assert_eq!(view.persistently_lossy(), vec![links[0]]);
        assert!(view.withheld().is_empty());
        assert!(view.baseline < LOSSY_ENTER);
        assert!(view.max_loss().unwrap() > LOSSY_ENTER);
    }

    /// Two persistently lossy links are named worst first, so the one replaced
    /// is the one losing most.
    #[test]
    fn persistently_lossy_links_are_named_worst_first() {
        let quality = LinkQuality::new();
        let links: Vec<SocketAddr> = (1..=8).map(addr).collect();
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        for link in &links[2..] {
            record_steady(&quality, *link, 2, 0, until);
        }
        record_steady(&quality, links[0], 30, 0, until);
        record_steady(&quality, links[1], 60, 0, until);
        assert_eq!(
            quality.view(&links).persistently_lossy(),
            vec![links[1], links[0]]
        );
    }

    /// One stall that declares many packets lost at once, on a quiet link,
    /// lifts the estimate for half an hour as it decays, but it is loss in one
    /// window: the peer is lossy (routing prices it) and never persistently
    /// lossy. Control: the same quiet link losing a packet now and then over
    /// the run is.
    #[test]
    fn one_burst_never_makes_a_peer_persistently_lossy() {
        let links: Vec<SocketAddr> = (1..=6).map(addr).collect();
        // Twenty minutes: the burst still holds the estimate over the exit
        // line (it falls below it after about half an hour).
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        let run = |burst: bool| {
            let quality = LinkQuality::new();
            for link in &links[1..] {
                record_steady(&quality, *link, 2, 0, until);
            }
            // 1000 packets, then 60 of the next 500 lost in one tick.
            quality.record(links[0], 1_000, 0, Duration::from_millis(50), 0);
            quality.record(links[0], 500, 60, Duration::from_millis(50), 2 * SEC);
            // Then a control-only trickle of 5 packets a tick.
            let mut at = 4 * SEC;
            let mut tick = 0u64;
            while at <= until {
                let lost = u64::from(!burst && tick % 30 == 0);
                quality.record(links[0], 5, lost, Duration::from_millis(50), at);
                at += 2 * SEC;
                tick += 1;
            }
            quality.view(&links)
        };
        let view = run(true);
        let loss = view
            .measured
            .iter()
            .find(|(a, _)| *a == links[0])
            .unwrap()
            .1;
        assert!(loss.lossy_since_nanos.is_some(), "the burst is lossy");
        assert!(loss.lossy_observed >= PERSISTENCE, "{loss:?}");
        assert_eq!(loss.lossy_intervals, 1);
        assert!(view.persistently_lossy().is_empty());
        assert_eq!(run(false).persistently_lossy(), vec![links[0]]);
    }

    /// A lossy peer that disconnects and comes back an hour later has been
    /// observed lossy for the time it reported, not for the hour, so it is not
    /// replaced on its first tick back.
    #[test]
    fn time_disconnected_does_not_count_toward_persistence() {
        let quality = LinkQuality::new();
        let peer = addr(1);
        record_steady(&quality, peer, 30, 0, 60 * SEC);
        let before = quality.peer(&peer).unwrap();
        assert!(before.lossy_since_nanos.is_some());
        let back = 3_600 * SEC;
        quality.record(peer, 500, 15, Duration::from_millis(50), back);
        let after = quality.peer(&peer).unwrap();
        assert!(
            after.lossy_observed <= before.lossy_observed + MAX_COUNTED_GAP,
            "{before:?} -> {after:?}"
        );
        assert!(after.lossy_observed < PERSISTENCE);
    }

    /// A sample stamped earlier than the last one (a path's final report)
    /// neither decays the evidence nor adds observed time, and still counts
    /// its packets.
    #[test]
    fn a_sample_older_than_the_last_counts_its_packets_only() {
        let quality = LinkQuality::new();
        let peer = addr(1);
        record_steady(&quality, peer, 30, 0, 60 * SEC);
        let before = quality.peer(&peer).unwrap();
        quality.record(peer, 100, 3, Duration::from_millis(50), 30 * SEC);
        let after = quality.peer(&peer).unwrap();
        assert_eq!(after.updated_nanos, before.updated_nanos);
        assert_eq!(after.lossy_observed, before.lossy_observed);
        assert!((after.evidence - before.evidence - 100.0).abs() < 1e-9);
    }

    /// Loss while the round trip stands well above the path's minimum is loss
    /// from filling a queue and is left out (and counted); the same loss at
    /// the minimum round trip is counted as the path's.
    #[test]
    fn loss_with_a_queue_built_is_left_out() {
        let run = |rtt_ms: u64| {
            let quality = LinkQuality::new();
            let peer = addr(1);
            // Clean ticks establish the 50 ms minimum.
            record_steady(&quality, peer, 0, 0, 20 * SEC);
            for tick in 0..30u64 {
                quality.record(
                    peer,
                    500,
                    15,
                    Duration::from_millis(rtt_ms),
                    (22 + 2 * tick) * SEC,
                );
            }
            let excluded = quality
                .decisions
                .queue_loss_ticks_excluded
                .load(Ordering::Relaxed);
            (quality.peer(&peer).unwrap(), excluded)
        };
        let (queued, excluded) = run(120);
        assert_eq!(excluded, 30);
        assert!(queued.loss < 0.002 + 1e-9, "{queued:?}");
        let (random, excluded) = run(52);
        assert_eq!(excluded, 0);
        assert!(random.loss > LOSSY_ENTER, "{random:?}");
    }

    /// The minimum round trip is taken afresh after [`MIN_RTT_WINDOW`], so a
    /// route change that raises the base round trip for good does not leave
    /// every later lossy tick looking queued.
    #[test]
    fn the_minimum_round_trip_follows_a_route_change() {
        let quality = LinkQuality::new();
        let peer = addr(1);
        record_steady(&quality, peer, 0, 0, 20 * SEC);
        let window = MIN_RTT_WINDOW.as_nanos() as u64;
        let mut at = 22 * SEC;
        while at <= window + 120 * SEC {
            quality.record(peer, 500, 15, Duration::from_millis(150), at);
            at += 2 * SEC;
        }
        let excluded = quality
            .decisions
            .queue_loss_ticks_excluded
            .load(Ordering::Relaxed);
        let loss = quality.peer(&peer).unwrap();
        assert!(excluded > 0, "loss right after the change looks queued");
        assert!(loss.loss > LOSSY_ENTER, "{excluded} {loss:?}");
    }

    #[test]
    fn a_node_whose_every_link_is_lossy_judges_none_of_them() {
        let quality = LinkQuality::new();
        let links: Vec<SocketAddr> = (1..=8).map(addr).collect();
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        for (i, link) in links.iter().enumerate() {
            // 2.4% to 3.8%: every link over the line, the node's own link.
            record_steady(&quality, *link, 24 + 2 * i as u64, 0, until);
        }
        let view = quality.view(&links);
        assert!(view.common_mode);
        assert!(view.persistently_lossy().is_empty());
        // The baseline is the node's own loss, so no link is twice it.
        assert!(view.baseline > LOSSY_ENTER);
        assert!(view.lossy.is_empty());
        assert!(view.withheld().is_empty(), "nothing would be replaced");
    }

    #[test]
    fn a_node_with_too_few_measured_links_drops_none_for_loss() {
        let quality = LinkQuality::new();
        let links: Vec<SocketAddr> = (1..=2).map(addr).collect();
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        record_steady(&quality, links[0], 30, 0, until);
        record_steady(&quality, links[1], 2, 0, until);
        let view = quality.view(&links);
        assert!(view.common_mode);
        assert!(view.persistently_lossy().is_empty());
        assert_eq!(view.withheld(), vec![links[0]]);
        assert_eq!(view.baseline, NEUTRAL_LOSS);
    }

    /// The boundaries of the common-mode test: three measured links with one
    /// lossy are too few to tell (held), four with one lossy are not (acted
    /// on), and exactly half lossy is common mode.
    #[test]
    fn common_mode_boundaries_three_versus_four_links_and_exactly_half() {
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        let view = |clean: u16, lossy: u16| {
            let quality = LinkQuality::new();
            let links: Vec<SocketAddr> = (1..=clean + lossy).map(addr).collect();
            for (i, link) in links.iter().enumerate() {
                let per_mille = if (i as u16) < lossy { 40 } else { 2 };
                record_steady(&quality, *link, per_mille, 0, until);
            }
            (quality.view(&links), links)
        };
        let (three, links) = view(2, 1);
        assert_eq!(three.measured.len(), 3);
        assert!(three.common_mode, "3 links: too few to judge");
        assert!(three.persistently_lossy().is_empty());
        assert_eq!(three.withheld(), vec![links[0]]);

        let (four, links) = view(3, 1);
        assert_eq!(four.measured.len(), MIN_LINKS_FOR_BASELINE);
        assert!(!four.common_mode, "4 links, 1 lossy");
        assert_eq!(four.persistently_lossy(), vec![links[0]]);

        let (half, _) = view(3, 3);
        assert!(half.common_mode, "exactly half lossy is common mode");
        assert!(half.persistently_lossy().is_empty());

        let (under_half, links) = view(4, 3);
        assert!(!under_half.common_mode, "3 of 7 lossy");
        assert_eq!(under_half.persistently_lossy().len(), 3);
        assert!(under_half.persistently_lossy().contains(&links[0]));
    }

    /// The router prices only an estimate with as much evidence as the lossy
    /// verdict needs.
    #[test]
    fn the_router_prices_only_an_estimate_with_enough_evidence() {
        let quality = LinkQuality::new();
        quality.record(addr(1), 600, 60, Duration::from_millis(50), 0);
        assert!(quality.peer(&addr(1)).unwrap().loss > LOSSY_ENTER);
        assert!(quality.priced(&addr(1)).is_none());
        quality.record(addr(1), 600, 60, Duration::from_millis(50), 2 * SEC);
        assert!(quality.priced(&addr(1)).is_some());
    }

    /// Several paths to one peer (a reconnect overlapping the old path's last
    /// report) recording at once lose no packets.
    #[test]
    fn concurrent_records_to_one_peer_lose_no_packets() {
        let quality = std::sync::Arc::new(LinkQuality::new());
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let quality = quality.clone();
                std::thread::spawn(move || {
                    for _ in 0..1_000 {
                        quality.record(addr(1), 10, 1, Duration::from_millis(50), 0);
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        let loss = quality.peer(&addr(1)).unwrap();
        assert!((loss.evidence - 40_000.0).abs() < 1e-6, "{loss:?}");
    }

    #[test]
    fn the_table_is_bounded() {
        let quality = LinkQuality::new();
        for port in 0..(MAX_TRACKED_PEERS as u16 + 10) {
            quality.record(addr(port), 1, 0, Duration::ZERO, u64::from(port));
        }
        assert!(quality.len() <= MAX_TRACKED_PEERS);
        // The newest survive, the oldest went.
        assert!(quality.peer(&addr(MAX_TRACKED_PEERS as u16 + 9)).is_some());
        assert!(quality.peer(&addr(0)).is_none());
    }

    #[test]
    fn throughput_model_matches_the_field_and_lab_figures() {
        let rtt = Duration::from_millis(100);
        let at_2 = loss_limited_throughput(0.02, rtt);
        assert!((95_000.0..115_000.0).contains(&at_2), "{at_2}");
        // 8 MiB at 5% takes over 2 minutes (lab: 140 s or more).
        let at_5 = loss_limited_throughput(0.05, rtt);
        let secs = 8.0 * 1024.0 * 1024.0 / at_5;
        assert!((110.0..160.0).contains(&secs), "{secs}");
        // Monotone: more loss, less throughput; longer RTT, less throughput.
        assert!(loss_limited_throughput(0.01, rtt) > at_2);
        assert!(loss_limited_throughput(0.02, rtt * 2) < at_2);
        assert_eq!(loss_limited_throughput(0.0, rtt), f64::INFINITY);
        // The RTT floor keeps loopback from pricing loss at nothing.
        assert!(loss_limited_throughput(0.02, Duration::ZERO).is_finite());
    }

    #[test]
    fn excess_time_is_zero_at_or_below_baseline_and_grows_with_loss() {
        let rtt = Duration::from_millis(100);
        let bytes = 64.0 * 1024.0;
        assert_eq!(excess_transfer_time(bytes, 0.002, 0.002, rtt), 0.0);
        assert_eq!(excess_transfer_time(bytes, 0.001, 0.002, rtt), 0.0);
        let at_1 = excess_transfer_time(bytes, 0.01, 0.002, rtt);
        let at_3 = excess_transfer_time(bytes, 0.03, 0.002, rtt);
        assert!(at_1 > 0.0 && at_3 > at_1, "{at_1} {at_3}");
        // Linear in size.
        let double = excess_transfer_time(2.0 * bytes, 0.03, 0.002, rtt);
        assert!((double - 2.0 * at_3).abs() < 1e-9);
    }
}
