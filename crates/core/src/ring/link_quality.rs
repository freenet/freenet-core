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
//! it near its minimum. A tick whose smoothed round trip stands at
//! [`QUEUE_RTT_MULTIPLE`] times the path's minimum (plus [`QUEUE_RTT_MARGIN`])
//! or more is left out of the estimate whether or not it lost packets (neither
//! its sent nor its lost packets count), and counted in
//! [`LossDecisionCounters::queue_ticks_excluded`]. Leaving out only the queued
//! ticks that lost packets would keep the clean ones and bias the estimate
//! low on exactly the jittery paths this module is for.
//!
//! At most [`MAX_QUEUE_EXCLUDED_SHARE`] of a path's recent packets (decayed
//! with the same half-life as the estimate) are left out; past that a queued
//! tick counts. The share is of packets, not ticks: a peer whose transfers
//! are queued and lossy while its idle keepalive ticks are clean would
//! otherwise have every transfer tick left out under a cap on ticks.
//!
//! On Wi-Fi, cellular or satellite paths, and on any path whose jitter
//! exceeds half its base round trip, loss and a raised round trip come
//! together, and so would a peer that delays acknowledgements while dropping
//! packets. Without the cap the filter would remove every lossy tick on such
//! a path and the estimate would stay at the prior. With it at least half of
//! the packets count, so on a path whose traffic is mostly queued most of
//! the queued packets count, and loss that always comes with a queue still
//! shows.
//!
//! The round trip cannot tell loss our sending caused from loss that comes
//! with a raised round trip for other reasons, so the cap errs both ways, by
//! the share of a path's recent packets that were queued:
//! - under half: every queued tick is left out, including real loss that
//!   comes only with a raised round trip (interference on a busy Wi-Fi path
//!   that raises it on one tick in five);
//! - a queued tick larger than the path's recent traffic is counted whole,
//!   so part of a bulk transfer on a path that was carrying only keepalives
//!   is counted, including loss the transfer's own queue caused. On a new path nothing is left out
//!   until the minimum round trip is known.
//!
//! `queue_ticks_excluded` and the router's `link_loss_changed_picks_total`
//! measure how often each side applies in the field.
//!
//! Losses are declared up to a round trip after their packets were sent, so
//! after a tick that was left out, a counted tick's losses beyond its own
//! sends are taken to be the left-out tick's and are not counted. Losses up
//! to its own sends are counted: they cannot be told apart from its own.
//!
//! The minimum is never forgotten, as for the transport's own loss gate
//! (`.claude/rules/transport.md`: a windowed minimum lets a long queue become
//! the baseline and switches the filter off under sustained load). A route
//! change that raises the base round trip then makes more ticks look queued,
//! so less is measured on that path, never more. On a path that is often
//! queued (bufferbloat) most ticks are left out and the estimate stays near
//! neutral: this module errs toward not pricing.
//!
//! A bottleneck with almost no buffer builds no queue and is not caught; its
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
//! - with no new packets the evidence fades toward the prior: the estimate
//!   moves back to neutral as the evidence nears [`PRIOR_PACKETS`], and the
//!   peer stops being priced or judged once it falls below
//!   [`MIN_EVIDENCE_PACKETS`], `log2(evidence / 1000)` half-lives (15 min
//!   each) after the last packet (about 1.5 h from 60,000 packets). New clean
//!   packets forgive it sooner.
//!
//! The decay runs on the time the transport reports for a path (the
//! simulation's virtual time in simulations), applied when a sample arrives.
//! An entry with no sample since the previous maintenance tick is decayed by
//! that tick instead, on the ring's clock ([`LinkQuality::age_idle`]), and the
//! next sample decays only the rest of its gap. So a disconnected peer's entry
//! is kept but fades: a lossy peer back within minutes keeps most of its
//! history, one back after an hour much less, and one that never comes back
//! stops being priced or judged. An entry with no sample for [`PERSISTENCE`]
//! of ring time (plus up to one maintenance tick: the first pass after a
//! sample does not count) stops being persistently lossy, and the lossy
//! windows are forgotten once the latest is [`PERSISTENCE`] old, so the
//! verdict needs recent loss. Timestamps
//! of different paths are never compared (eviction is by ring time without a
//! sample too), so a late report or a transport clock restarted by an
//! endpoint rebuild cannot age or evict other entries. A sample more than
//! [`CLOCK_RESTART_GAP`] older than its own entry's last one is that entry's
//! path on a restarted clock: the entry's verdict (lossy time and windows,
//! read on the old clock) is cleared and the entry is re-anchored on the new
//! clock, keeping its packet evidence, so decay and forgetting resume at once.
//! If a report from the old clock arrives after that (an old path still
//! reporting during the rebuild), it reads as a gap as long as the old clock
//! is ahead and decays the entry's evidence by that much (to almost nothing
//! when the old endpoint ran for hours), and its own packets then stand
//! nearly alone: a lossy final tick can price the peer until newer samples
//! outweigh it, while the next new-clock sample clears the verdict again.
//! Endpoint rebuild is off today.
//!
//! # Common mode
//!
//! If this node's own access link is bad, every path loses. Routing around
//! every peer is impossible, and preferring lossy links as drop victims would
//! only churn. Both consumers therefore judge a peer against the node's own
//! baseline, the median loss over its measured links ([`LossView::baseline`]),
//! and topology prefers no link when most measured links are lossy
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
/// about 1.64%, and over 10,000 as about 1.91%. A 2 s tick of a busy data path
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

/// How far a sample may be stamped behind its entry's last sample and still
/// be a late report. A path's final report is stamped with its last tick,
/// within a tick (2 s) of the latest sample of any path to the same address on
/// the same clock; a sample further back than this is taken as the path's
/// transport clock restarting (an endpoint rebuild builds a new clock), see
/// [`LinkQuality::record`]. The exceptions are a path whose acknowledgement
/// watch never ticked or stopped (its final report carries an old stamp)
/// while another path to the same address stayed up for more than this: its
/// report then clears that address's verdict, and the next sample decays the
/// evidence again over the stale stamp's age, both toward less pricing.
const CLOCK_RESTART_GAP: Duration = MAX_COUNTED_GAP;

/// Distinct [`LOSSY_INTERVAL`] windows in which a lossy peer must have had a
/// tick losing at least [`LOSSY_EXIT`] of its packets before connection
/// management acts on it. One stall that declares many packets lost at once
/// lifts the estimate for half an hour as it decays; without this it would
/// pass [`PERSISTENCE`] with no further loss. A tick counts toward a window
/// only if it sent at least [`MIN_WINDOW_TICK_PACKETS`] and lost at least
/// [`MIN_WINDOW_TICK_LOSSES`].
pub(crate) const MIN_LOSSY_INTERVALS: u32 = 3;

/// The fewest packets a tick must send to count toward a lossy window: on a
/// control-only trickle one spurious loss in a handful of packets is far over
/// [`LOSSY_EXIT`] and says nothing, so a stall followed by such ticks must not
/// make a peer persistently lossy. At 100 packets one loss is 1%.
pub(crate) const MIN_WINDOW_TICK_PACKETS: u64 = 100;

/// The fewest packets a tick must lose to count toward a lossy window. With
/// [`MIN_WINDOW_TICK_PACKETS`] alone, one stray loss in a tick of 100 to 166
/// packets is over [`LOSSY_EXIT`], so a burst plus one stray loss in each of
/// two later windows would make a quiet link persistently lossy. A path
/// losing 2% of 100-packet ticks loses three or more in about a third of its
/// ticks, so a window of 60 ticks still counts.
pub(crate) const MIN_WINDOW_TICK_LOSSES: u64 = 3;

/// A tick whose smoothed round trip is at least this multiple of the path's
/// minimum (plus [`QUEUE_RTT_MARGIN`]) is taken as a tick in which our own
/// sending filled a bottleneck queue, and left out (module docs, "Loss our own
/// sending caused").
pub(crate) const QUEUE_RTT_MULTIPLE: f64 = 1.5;

/// Added to the queue threshold so a few milliseconds of jitter on a short
/// path does not read as a queue.
pub(crate) const QUEUE_RTT_MARGIN: Duration = Duration::from_millis(5);

/// The largest share of a path's recent packets the queue filter may leave
/// out (module docs, "Loss our own sending caused").
pub(crate) const MAX_QUEUE_EXCLUDED_SHARE: f64 = 0.5;

/// When at least this share of measured links is lossy, the loss is taken to
/// be this node's own access link, and topology prefers none as a victim.
pub(crate) const COMMON_MODE_SHARE: f64 = 0.5;

/// Measured links needed before [`LossView::common_mode`] or the baseline are
/// judged from them; with fewer, the baseline is [`NEUTRAL_LOSS`] and the node
/// is treated as common-mode lossy whenever any measured link is lossy, so a
/// node with two links never prefers one as a victim for loss.
///
/// A fixed statistical minimum, not derived from `min_connections` or
/// `max_connections`: it is the fewest links whose median says anything about
/// this node's own access link (with three, one lossy link is a third of
/// them), which does not change with how many links the node may have. A node
/// configured with fewer than four busy links therefore never prefers a link
/// as a victim for loss; routing still prices it.
pub(crate) const MIN_LINKS_FOR_BASELINE: usize = 4;

/// Peers tracked per connection the node may hold: the table holds the current
/// connections and peers recently disconnected, kept so a lossy peer that
/// reconnects soon is not taken as clean. Past the cap the entries longest
/// without a sample (ring time, [`LinkQuality::age_idle`]), then those with
/// the least evidence, are dropped, a batch of a sixteenth at a time, and
/// counted
/// ([`LossDecisionCounters::evicted`]).
const TRACKED_PEERS_PER_CONNECTION: usize = 16;

/// The least the table holds, whatever `max_connections` is.
const MIN_TRACKED_PEERS: usize = 256;

/// The `max_connections` assumed by [`LinkQuality::new`] (the regular peer
/// default), giving a 1024-entry table.
#[cfg(test)]
const DEFAULT_MAX_CONNECTIONS: usize = 64;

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
    /// Distinct [`LOSSY_INTERVAL`] windows with a tick that lost at least
    /// [`LOSSY_EXIT`] of its packets, counted in order and forgotten once the
    /// latest is [`PERSISTENCE`] old, after [`PERSISTENCE`] of ring time with
    /// no sample, when the verdict ends, or when the path's clock restarts.
    pub lossy_intervals: u32,
    /// When the last sample arrived, in the transport's clock.
    pub updated_nanos: u64,
}

#[derive(Debug, Clone, Copy)]
struct Entry {
    sent: f64,
    lost: f64,
    rtt: Duration,
    /// The least smoothed round trip seen; zero before the first.
    min_rtt: Duration,
    /// Packets reported, and those of them the queue filter left out, both
    /// decayed like `sent` (which counts only the packets kept): the filter's
    /// cap ([`MAX_QUEUE_EXCLUDED_SHARE`]).
    reported: f64,
    excluded: f64,
    /// Whether the last tick that sent packets was left out. Losses the next
    /// counted tick declares beyond its own sends are for packets sent
    /// earlier, so after a left-out tick they are not counted (module docs).
    last_excluded: bool,
    /// Whether a sample arrived since the previous [`LinkQuality::age_idle`].
    sampled: bool,
    /// Time [`LinkQuality::age_idle`] has already decayed this entry for since
    /// its last sample, so the next sample does not decay that time again.
    idle_aged_nanos: u64,
    /// Ring time without a sample, summed by [`LinkQuality::age_idle`]: the
    /// eviction order, and what ends the verdict of a path gone quiet.
    idle_nanos: u64,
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

    fn to_view(&self) -> PeerLoss {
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

    /// Whether a tick at round trip `rtt` looks like one in which our sending
    /// filled a queue: the round trip well above the path's minimum.
    fn queued(&self, rtt: Duration) -> bool {
        !rtt.is_zero()
            && !self.min_rtt.is_zero()
            && rtt.as_secs_f64()
                >= self.min_rtt.as_secs_f64() * QUEUE_RTT_MULTIPLE + QUEUE_RTT_MARGIN.as_secs_f64()
    }

    /// Keep the path's minimum round trip. Never forgotten (module docs).
    fn note_rtt(&mut self, rtt: Duration) {
        if !rtt.is_zero() && (self.min_rtt.is_zero() || rtt < self.min_rtt) {
            self.min_rtt = rtt;
        }
    }

    /// Forget the lossy windows once the latest is [`PERSISTENCE`] old, on
    /// every sample: the verdict needs recent loss, so one long transfer that
    /// lost packets stops counting once its loss is that old, whether or not
    /// the path is still sending.
    fn forget_stale_lossy_windows(&mut self, now_nanos: u64) {
        let interval = now_nanos / LOSSY_INTERVAL.as_nanos() as u64;
        let stale = PERSISTENCE.as_nanos() as u64 / LOSSY_INTERVAL.as_nanos() as u64;
        if self
            .last_lossy_interval
            .is_some_and(|last| interval.saturating_sub(last) >= stale)
        {
            self.lossy_intervals = 0;
            self.last_lossy_interval = None;
        }
    }

    fn count_lossy_interval(&mut self, now_nanos: u64) {
        let interval = now_nanos / LOSSY_INTERVAL.as_nanos() as u64;
        // Only a later window adds: a late sample stamped in an earlier
        // window (a final report, or a second path to the same address)
        // would otherwise count a window twice.
        if self.last_lossy_interval.is_none_or(|last| interval > last) {
            self.last_lossy_interval = Some(interval);
            self.lossy_intervals = self.lossy_intervals.saturating_add(1);
        }
    }
}

/// Counts of what connection management did with loss, recorded where each
/// decision is made.
#[derive(Debug, Default)]
pub(crate) struct LossDecisionCounters {
    /// Topology decisions (drop or swap victim) whose pick the lossy
    /// preference changed: the chosen peer is persistently lossy and differs
    /// from the peer chosen without the preference. One per decision, so a
    /// maintenance tick that re-selects a victim whose drop is pending counts
    /// again.
    pub lossy_victims: AtomicU64,
    /// Path ticks left out of the estimate because the round trip showed a
    /// queue our own sending built (module docs).
    pub queue_ticks_excluded: AtomicU64,
    /// Entries dropped because the table was full.
    pub evicted: AtomicU64,
    /// Next-hop decisions in which some candidate's loss was charged.
    pub priced_decisions: AtomicU64,
    /// Next-hop decisions whose first pick the loss charge changed.
    pub loss_changed_picks: AtomicU64,
}

/// The per-node table of per-peer loss estimates. One per node, shared by the
/// transport (writer) and the ring (readers).
#[derive(Debug)]
pub(crate) struct LinkQuality {
    peers: DashMap<SocketAddr, Entry>,
    /// The most entries kept ([`TRACKED_PEERS_PER_CONNECTION`]).
    cap: usize,
    pub(crate) decisions: LossDecisionCounters,
}

impl LinkQuality {
    /// A table sized for a node with the default 64 connections.
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::for_max_connections(DEFAULT_MAX_CONNECTIONS)
    }

    /// A table sized for a node that may hold `max_connections` connections.
    pub(crate) fn for_max_connections(max_connections: usize) -> Self {
        Self {
            peers: crate::util::compact_dashmap::compact_dashmap(),
            cap: max_connections
                .saturating_mul(TRACKED_PEERS_PER_CONNECTION)
                .max(MIN_TRACKED_PEERS),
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
        if !self.peers.contains_key(&remote) && self.peers.len() >= self.cap {
            self.evict_oldest();
        }
        let mut entry = self.peers.entry(remote).or_insert(Entry {
            sent: 0.0,
            lost: 0.0,
            rtt,
            min_rtt: Duration::ZERO,
            reported: 0.0,
            excluded: 0.0,
            last_excluded: false,
            sampled: true,
            idle_aged_nanos: 0,
            idle_nanos: 0,
            lossy_since_nanos: None,
            lossy_observed_nanos: 0,
            lossy_intervals: 0,
            last_lossy_interval: None,
            updated_nanos: now_nanos,
        });
        let entry = entry.value_mut();
        // Far older than this entry's last sample: not a late report but the
        // path's transport clock restarted. Lossy time and windows read on
        // the old clock cannot be compared with the new one, so the verdict
        // is cleared and must be earned again; the entry is re-anchored on
        // the new clock so it decays and forgets from here. Only this entry's
        // own timestamps are compared.
        if now_nanos.saturating_add(CLOCK_RESTART_GAP.as_nanos() as u64) < entry.updated_nanos {
            tracing::info!(
                %remote,
                behind_secs = (entry.updated_nanos - now_nanos) / 1_000_000_000,
                "Link-quality: path clock went back; cleared the peer's lossy verdict"
            );
            entry.lossy_since_nanos = None;
            entry.lossy_observed_nanos = 0;
            entry.lossy_intervals = 0;
            entry.last_lossy_interval = None;
            // Idle time decayed before the restart is not owed by the new
            // clock: keeping it would leave the next stretch undecayed.
            entry.idle_aged_nanos = 0;
            entry.updated_nanos = now_nanos;
        }
        // A sample older than the last one (the final report of a path, stamped
        // with its last tick) neither decays nor adds observed time.
        let elapsed = now_nanos.saturating_sub(entry.updated_nanos);
        // Time the idle pass already decayed is not decayed again. A sample
        // that does not advance past the last one (a final report stamped
        // with an earlier tick) leaves the rest of it for the next sample.
        let keep = decay_factor(elapsed.saturating_sub(entry.idle_aged_nanos));
        entry.idle_aged_nanos = entry.idle_aged_nanos.saturating_sub(elapsed);
        entry.idle_nanos = 0;
        entry.sampled = true;
        entry.reported = entry.reported * keep + sent as f64;
        entry.excluded *= keep;
        let follows_excluded = entry.last_excluded;
        let exclude = sent > 0
            && entry.queued(rtt)
            && entry.excluded + sent as f64 <= MAX_QUEUE_EXCLUDED_SHARE * entry.reported;
        if sent > 0 {
            entry.last_excluded = exclude;
        }
        entry.note_rtt(rtt);
        let (sent, lost) = if exclude {
            entry.excluded += sent as f64;
            self.decisions
                .queue_ticks_excluded
                .fetch_add(1, Ordering::Relaxed);
            (0, 0)
        } else if follows_excluded {
            (sent, lost.min(sent))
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
        let tick_lossy = sent >= MIN_WINDOW_TICK_PACKETS
            && lost >= MIN_WINDOW_TICK_LOSSES
            && lost as f64 >= LOSSY_EXIT * sent as f64;
        let loss = entry.posterior();
        entry.forget_stale_lossy_windows(now_nanos);
        // Observed lossy time and windows are kept against the lossy line
        // alone; the comparison with the node's baseline is made when a view
        // is taken (`LossView`), so a link that has been over the line for a
        // while counts as persistent at once if the baseline later falls.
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

    /// Decay every entry that had no sample since the previous call by
    /// `elapsed`, on the ring's clock (the maintenance tick). An entry whose
    /// path stopped reporting (closed, or the peer moved to the legacy
    /// transport) then fades with the same half-life instead of keeping its
    /// last estimate for ever. Entries still sampled are decayed by
    /// [`Self::record`]; the time decayed here is remembered so their next
    /// sample does not decay it again. No transport timestamps are compared,
    /// so a path whose reports are late or on another clock cannot age the
    /// others.
    pub(crate) fn age_idle(&self, elapsed: Duration) {
        let elapsed_nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let keep = decay_factor(elapsed_nanos);
        for mut entry in self.peers.iter_mut() {
            let entry = entry.value_mut();
            if std::mem::take(&mut entry.sampled) {
                continue;
            }
            entry.sent *= keep;
            entry.lost *= keep;
            entry.reported *= keep;
            entry.excluded *= keep;
            entry.idle_aged_nanos = entry.idle_aged_nanos.saturating_add(elapsed_nanos);
            entry.idle_nanos = entry.idle_nanos.saturating_add(elapsed_nanos);
            if entry.idle_nanos >= PERSISTENCE.as_nanos() as u64 {
                // A path silent this long says nothing about the peer now.
                entry.lossy_since_nanos = None;
                entry.lossy_observed_nanos = 0;
                entry.lossy_intervals = 0;
                entry.last_lossy_interval = None;
            }
        }
    }

    fn evict_oldest(&self) {
        // Longest without a sample first, in ring time: transport timestamps
        // of different paths are not comparable (module docs).
        // Among entries equally idle (all sampled since the last pass), the
        // least evidence goes first, so a burst of new addresses evicts each
        // other before the live connections routing has measured.
        let mut ages: Vec<(u64, f64, SocketAddr)> = self
            .peers
            .iter()
            .map(|entry| (entry.value().idle_nanos, entry.value().sent, *entry.key()))
            .collect();
        ages.sort_unstable_by(|(a_idle, a_sent, _), (b_idle, b_sent, _)| {
            b_idle.cmp(a_idle).then(a_sent.total_cmp(b_sent))
        });
        let mut removed = 0u64;
        for (_, _, addr) in ages.into_iter().take(self.cap / 16) {
            if self.peers.remove(&addr).is_some() {
                removed += 1;
            }
        }
        self.decisions.evicted.fetch_add(removed, Ordering::Relaxed);
        tracing::info!(
            removed,
            cap = self.cap,
            "Link-quality table full: dropped the peers longest without a sample, then least measured"
        );
    }

    /// The estimate for `peer`, if any packet to it was measured.
    pub(crate) fn peer(&self, peer: &SocketAddr) -> Option<PeerLoss> {
        self.peers.get(peer).map(|entry| entry.to_view())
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
        let tracked: Vec<(SocketAddr, PeerLoss)> = links
            .into_iter()
            .filter_map(|addr| self.peer(addr).map(|loss| (*addr, loss)))
            .collect();
        let tracked_count = tracked.len();
        let measured: Vec<(SocketAddr, PeerLoss)> = tracked
            .into_iter()
            .filter(|(_, loss)| loss.evidence >= MIN_EVIDENCE_PACKETS)
            .collect();
        let mut view = LossView::from_measured(measured);
        view.below_bar = tracked_count - view.measured.len();
        view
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
        snapshot.link_loss_below_bar_links = Some(view.below_bar as u64);
        snapshot.link_loss_victims_total =
            Some(self.decisions.lossy_victims.load(Ordering::Relaxed));
        snapshot.link_loss_queue_ticks_excluded_total =
            Some(self.decisions.queue_ticks_excluded.load(Ordering::Relaxed));
        snapshot.link_loss_evicted_total = Some(self.decisions.evicted.load(Ordering::Relaxed));
        snapshot.link_loss_priced_decisions_total =
            Some(self.decisions.priced_decisions.load(Ordering::Relaxed));
        snapshot.link_loss_changed_picks_total =
            Some(self.decisions.loss_changed_picks.load(Ordering::Relaxed));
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
    /// Links with an estimate but less evidence than [`MIN_EVIDENCE_PACKETS`]:
    /// measured, not yet judged or priced.
    pub below_bar: usize,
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
            below_bar: 0,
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
/// victim preference. On unless the operator sets
/// `FREENET_ROUTING_LOSS_PRICING=0` (`router::loss_pricing_env_enabled`,
/// warned about at startup); a test can switch it off on its own thread
/// ([`disable_loss_pricing`]) to run the same network without them. The
/// table is filled either way, so what was measured is still reported.
pub(crate) fn loss_pricing_enabled() -> bool {
    #[cfg(test)]
    {
        if TEST_LOSS_PRICING_OFF.with(|cell| cell.get()) {
            return false;
        }
    }
    crate::router::loss_pricing_env_enabled()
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
    /// lossy, even when the control-only trickle after it loses one of its
    /// five packets now and then (a raw 20%, which says nothing about the
    /// path: [`MIN_WINDOW_TICK_PACKETS`]), or when one tick in each 2-minute
    /// window sends 100 packets and loses one of them
    /// ([`MIN_WINDOW_TICK_LOSSES`]). Control: the same burst followed by busy
    /// ticks losing 2% is persistently lossy.
    #[test]
    fn one_burst_never_makes_a_peer_persistently_lossy() {
        let links: Vec<SocketAddr> = (1..=6).map(addr).collect();
        // Twenty minutes: the burst still holds the estimate over the exit
        // line (it falls below it after about half an hour).
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        #[derive(Clone, Copy)]
        enum After {
            Trickle,
            StrayPerWindow,
            Busy,
        }
        let run = |after: After| {
            let quality = LinkQuality::new();
            for link in &links[1..] {
                record_steady(&quality, *link, 2, 0, until);
            }
            // 1000 packets, then 60 of the next 500 lost in one tick.
            quality.record(links[0], 1_000, 0, Duration::from_millis(50), 0);
            quality.record(links[0], 500, 60, Duration::from_millis(50), 2 * SEC);
            let mut at = 4 * SEC;
            let mut tick = 0u64;
            while at <= until {
                let (sent, lost) = match after {
                    After::Busy => (200, 4),
                    After::Trickle => (5, u64::from(tick % 30 == 0)),
                    // One tick a minute: two per window, each 100 packets
                    // with one lost (1%, over the exit line).
                    After::StrayPerWindow if tick % 30 == 0 => (100, 1),
                    After::StrayPerWindow => (5, 0),
                };
                quality.record(links[0], sent, lost, Duration::from_millis(50), at);
                at += 2 * SEC;
                tick += 1;
            }
            quality.view(&links)
        };
        for after in [After::Trickle, After::StrayPerWindow] {
            let view = run(after);
            let loss = view
                .measured
                .iter()
                .find(|(a, _)| *a == links[0])
                .unwrap()
                .1;
            assert!(loss.lossy_since_nanos.is_some(), "the burst is lossy");
            assert!(loss.lossy_observed >= PERSISTENCE, "{loss:?}");
            // The burst's one window, forgotten once ten minutes old.
            assert_eq!(loss.lossy_intervals, 0, "{loss:?}");
            assert!(view.persistently_lossy().is_empty());
        }
        assert_eq!(run(After::Busy).persistently_lossy(), vec![links[0]]);
    }

    /// A tick counts toward a lossy window only from
    /// [`MIN_WINDOW_TICK_PACKETS`] packets sent and
    /// [`MIN_WINDOW_TICK_LOSSES`] lost: three losses in 99 do not count, nor
    /// do two in 100; three in 100 do.
    #[test]
    fn a_window_needs_a_tick_of_at_least_the_floor_of_packets_and_losses() {
        let windows = |sent: u64, lost: u64| {
            let quality = LinkQuality::new();
            quality.record(addr(1), 5_000, 150, Duration::from_millis(50), 0);
            let interval = LOSSY_INTERVAL.as_nanos() as u64;
            for k in 1..=3u64 {
                quality.record(addr(1), sent, lost, Duration::from_millis(50), k * interval);
            }
            quality.peer(&addr(1)).unwrap().lossy_intervals
        };
        // Literal values: a test reading the constants would follow a change
        // to them and pass.
        assert_eq!(windows(99, 3), 1);
        assert_eq!(windows(100, 2), 1);
        assert_eq!(windows(100, 3), 4);
    }

    /// The persistence a link accumulated over the lossy line counts as soon
    /// as it is also twice the baseline, whenever that happens: the baseline
    /// is applied when the view is taken, not when time is counted.
    #[test]
    fn persistence_is_counted_against_the_line_and_judged_against_the_baseline() {
        let quality = LinkQuality::new();
        let links: Vec<SocketAddr> = (1..=6).map(addr).collect();
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        record_steady(&quality, links[0], 30, 0, until);
        // Every other link as lossy as it: the baseline hides it.
        for link in &links[1..] {
            record_steady(&quality, *link, 30, 0, until);
        }
        assert!(quality.view(&links).persistently_lossy().is_empty());
        // The others alone: links[0] is at once persistently lossy against them.
        let clean: Vec<SocketAddr> = (11..=15).map(addr).collect();
        for link in &clean {
            record_steady(&quality, *link, 2, 0, until);
        }
        let mut judged = vec![links[0]];
        judged.extend(&clean);
        assert_eq!(quality.view(&judged).persistently_lossy(), vec![links[0]]);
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
        assert!(
            after.lossy_since_nanos.is_some(),
            "still lossy after the gap, so the bound above is what holds it back"
        );
    }

    /// A sample stamped earlier than the last one (a path's final report,
    /// up to [`CLOCK_RESTART_GAP`] behind) neither decays the evidence nor
    /// adds observed time, and still counts its packets.
    #[test]
    fn a_sample_older_than_the_last_counts_its_packets_only() {
        let quality = LinkQuality::new();
        let peer = addr(1);
        record_steady(&quality, peer, 30, 0, 60 * SEC);
        let before = quality.peer(&peer).unwrap();
        // A literal, not the constant, so the test does not follow it.
        let behind = 10 * SEC;
        quality.record(peer, 100, 3, Duration::from_millis(50), 60 * SEC - behind);
        let after = quality.peer(&peer).unwrap();
        assert_eq!(after.updated_nanos, before.updated_nanos);
        assert_eq!(after.lossy_observed, before.lossy_observed);
        assert!((after.evidence - before.evidence - 100.0).abs() < 1e-9);
    }

    /// A path whose transport clock restarts (an endpoint rebuild) does not
    /// keep a verdict earned on the old clock: its next sample, far behind the
    /// entry's last, clears the lossy time and windows and re-anchors the
    /// entry, which then decays from the new clock. Its evidence is kept.
    /// Control: a late report just inside [`CLOCK_RESTART_GAP`] changes
    /// nothing.
    #[test]
    fn a_restarted_path_clock_clears_the_verdict_and_resumes_decay() {
        let links: Vec<SocketAddr> = (1..=6).map(addr).collect();
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        let quality = LinkQuality::new();
        for link in &links[1..] {
            record_steady(&quality, *link, 2, 0, until);
        }
        let mut at = 0;
        while at <= until {
            quality.record(links[0], 200, 4, Duration::from_millis(50), at);
            at += 2 * SEC;
        }
        let last = at - 2 * SEC;
        assert_eq!(quality.view(&links).persistently_lossy(), vec![links[0]]);
        // Control: a late report stamped just inside the gap.
        // A literal, not the constant, so the test does not follow it.
        let late = last - 10 * SEC;
        quality.record(links[0], 5, 0, Duration::from_millis(50), late);
        assert_eq!(quality.view(&links).persistently_lossy(), vec![links[0]]);
        // The endpoint is down for three minutes of ring time, aged by two
        // maintenance passes (the first skips an entry sampled since the last
        // one), then the clock restarts: the next sample is stamped 2 s.
        quality.age_idle(Duration::from_secs(60));
        quality.age_idle(Duration::from_secs(180));
        let before = quality.peer(&links[0]).unwrap();
        quality.record(links[0], 5, 0, Duration::from_millis(50), 2 * SEC);
        let restarted = quality.peer(&links[0]).unwrap();
        assert!(quality.view(&links).persistently_lossy().is_empty());
        assert_eq!(restarted.lossy_intervals, 0, "{restarted:?}");
        assert_eq!(restarted.lossy_observed, Duration::ZERO, "{restarted:?}");
        assert_eq!(restarted.updated_nanos, 2 * SEC);
        assert!((restarted.evidence - before.evidence - 5.0).abs() < 1e-6);
        // Decay resumes on the new clock, with no credit left from the idle
        // time before the restart: one half-life later, half is left.
        quality.record(
            links[0],
            0,
            0,
            Duration::from_millis(50),
            2 * SEC + 900 * SEC,
        );
        let faded = quality.peer(&links[0]).unwrap();
        assert!(
            (faded.evidence - restarted.evidence * 0.5).abs() < 1e-6 * restarted.evidence,
            "{restarted:?} {faded:?}"
        );
    }

    /// A tick while the round trip stands well above the path's minimum is
    /// one in which our sending built a queue, and is left out (and counted);
    /// the same loss at the minimum round trip is counted as the path's. The
    /// boundary is `1.5 * min + 5 ms`: 80 ms over a 50 ms minimum, so 81 ms
    /// is queued and 79 ms is not.
    #[test]
    fn a_tick_with_a_queue_built_is_left_out() {
        let run = |rtt_ms: u64| {
            let quality = LinkQuality::new();
            let peer = addr(1);
            // Ten minutes of clean ticks establish the 50 ms minimum, and
            // enough ticks that 30 queued ones stay under the cap.
            record_steady(&quality, peer, 0, 0, 600 * SEC);
            for tick in 0..30u64 {
                quality.record(
                    peer,
                    500,
                    15,
                    Duration::from_millis(rtt_ms),
                    (602 + 2 * tick) * SEC,
                );
            }
            let excluded = quality
                .decisions
                .queue_ticks_excluded
                .load(Ordering::Relaxed);
            (quality.peer(&peer).unwrap(), excluded)
        };
        let (queued, excluded) = run(120);
        assert_eq!(excluded, 30);
        assert!(queued.loss < 0.002 + 1e-9, "{queued:?}");
        let (just_over, excluded) = run(81);
        assert_eq!(excluded, 30, "{just_over:?}");
        let (random, excluded) = run(79);
        assert_eq!(excluded, 0);
        // Counted: 30 ticks of 500 packets more evidence, and the loss raised.
        assert!(random.evidence > queued.evidence + 14_000.0, "{random:?}");
        assert!(random.loss > 2.0 * queued.loss, "{random:?} {queued:?}");
    }

    /// A queued tick is left out whether or not it lost packets: keeping the
    /// clean queued ticks while dropping the lossy ones would bias the
    /// estimate low on jittery paths.
    #[test]
    fn a_queued_tick_is_left_out_even_without_loss() {
        let quality = LinkQuality::new();
        let peer = addr(1);
        record_steady(&quality, peer, 0, 0, 20 * SEC);
        let before = quality.peer(&peer).unwrap().evidence;
        quality.record(peer, 500, 0, Duration::from_millis(120), 22 * SEC);
        assert_eq!(
            quality
                .decisions
                .queue_ticks_excluded
                .load(Ordering::Relaxed),
            1
        );
        let after = quality.peer(&peer).unwrap().evidence;
        assert!(after <= before, "{before} -> {after}");
    }

    /// A path whose loss always comes with a raised round trip (Wi-Fi,
    /// cellular, or a peer delaying acknowledgements while it drops packets)
    /// is not hidden by the queue filter: after an hour of 3% loss at a
    /// sustained queued round trip, the filter has left out about half of the
    /// ticks ([`MAX_QUEUE_EXCLUDED_SHARE`]) and the peer reads lossy. That it
    /// is still leaving ticks out at the end of the hour also shows the
    /// minimum round trip was never forgotten: a sustained queue does not
    /// become the baseline.
    #[test]
    fn loss_that_always_comes_with_a_queue_is_not_hidden() {
        let quality = LinkQuality::new();
        let peer = addr(1);
        record_steady(&quality, peer, 0, 0, 20 * SEC);
        let excluded = || {
            quality
                .decisions
                .queue_ticks_excluded
                .load(Ordering::Relaxed)
        };
        let mut at = 22 * SEC;
        let mut ticks = 0u64;
        let mut excluded_in_last_ten_minutes = 0;
        while at <= 3_600 * SEC {
            let before = excluded();
            quality.record(peer, 500, 15, Duration::from_millis(150), at);
            if at > 3_000 * SEC {
                excluded_in_last_ten_minutes += excluded() - before;
            }
            at += 2 * SEC;
            ticks += 1;
        }
        let share = excluded() as f64 / ticks as f64;
        assert!((0.45..=0.55).contains(&share), "{share}");
        assert!(
            excluded_in_last_ten_minutes > 100,
            "the minimum was forgotten"
        );
        let loss = quality.peer(&peer).unwrap();
        assert!(loss.loss > LOSSY_ENTER, "{loss:?}");
    }

    /// The cap is on packets, not ticks: a peer whose transfer ticks (one in
    /// three) are queued and lose 3% while its keepalive ticks between them
    /// are clean still reads lossy. Under a cap on ticks every transfer tick
    /// would be left out and the estimate would stay at the prior.
    #[test]
    fn queued_lossy_transfers_between_clean_keepalives_are_not_hidden() {
        let quality = LinkQuality::new();
        let peer = addr(1);
        record_steady(&quality, peer, 0, 0, 20 * SEC);
        let mut at = 22 * SEC;
        let mut tick = 0u64;
        while at <= 3_600 * SEC {
            if tick % 3 == 0 {
                quality.record(peer, 500, 15, Duration::from_millis(150), at);
            } else {
                quality.record(peer, 5, 0, Duration::from_millis(50), at);
            }
            at += 2 * SEC;
            tick += 1;
        }
        let loss = quality.peer(&peer).unwrap();
        assert!(loss.loss > LOSSY_ENTER, "{loss:?}");
    }

    /// An entry whose path stops reporting (closed, or the peer moved to the
    /// legacy transport) is decayed by the maintenance tick: its evidence
    /// fades with the half-life, so a link that was persistently
    /// lossy is, three hours later, neither priced nor judged, while the paths
    /// still reporting are.
    #[test]
    fn an_entry_whose_path_stopped_reporting_fades() {
        let quality = LinkQuality::new();
        let gone = addr(1);
        let others: Vec<SocketAddr> = (2..=6).map(addr).collect();
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        record_steady(&quality, gone, 30, 0, until);
        for link in &others {
            record_steady(&quality, *link, 2, 0, until);
        }
        let mut links = vec![gone];
        links.extend(&others);
        assert!(quality.priced(&gone).is_some());
        assert_eq!(quality.view(&links).persistently_lossy(), vec![gone]);
        // Three hours of maintenance ticks with samples on the other paths
        // only. Their samples carry their own decay, so ageing must not touch
        // them.
        let mut at = until;
        for _ in 0..180 {
            for link in &others {
                quality.record(*link, 500, 1, Duration::from_millis(50), at + 2 * SEC);
            }
            at += 60 * SEC;
            quality.age_idle(Duration::from_secs(60));
        }
        let aged = quality.peer(&gone).unwrap();
        assert!(aged.evidence < MIN_EVIDENCE_PACKETS, "{aged:?}");
        assert!(quality.priced(&gone).is_none());
        let view = quality.view(&links);
        assert!(view.measured.iter().all(|(a, _)| *a != gone));
        assert!(view.persistently_lossy().is_empty());
        assert_eq!(view.below_bar, 1, "{view:?}");
        // The others are still measured: only the silent entry faded.
        assert_eq!(view.measured.len(), others.len());
        // 500 packets a minute decayed once per minute settle at
        // 500 / (1 - keep); decayed twice (by the sample and by the idle
        // pass) they would settle near half that.
        let keep = 0.5f64.powf(60.0 / HALF_LIFE.as_secs_f64());
        let steady = 500.0 / (1.0 - keep);
        let kept = quality.peer(&others[0]).unwrap().evidence;
        assert!(kept > 0.9 * steady, "{kept} vs {steady}");
    }

    /// Time the idle pass already decayed is not decayed again by the next
    /// sample, and a sample stamped on a different clock (a late final report,
    /// a rebuilt endpoint's new epoch) neither ages other entries nor is aged
    /// by them.
    #[test]
    fn idle_ageing_counts_each_interval_once_and_compares_no_clocks() {
        let quality = LinkQuality::new();
        let peer = addr(1);
        let other = addr(2);
        quality.record(peer, 100_000, 0, Duration::from_millis(50), 0);
        quality.record(other, 100_000, 0, Duration::from_millis(50), 0);
        quality.age_idle(Duration::from_secs(60)); // both sampled: untouched
        assert!(quality.peer(&peer).unwrap().evidence > 99_999.0);
        let half_life = Duration::from_secs(900);
        quality.age_idle(half_life);
        let halved = quality.peer(&peer).unwrap().evidence;
        assert!((halved - 50_000.0).abs() < 50.0, "{halved}");
        // A sample one half-life later on the transport clock adds its packets
        // without halving the evidence a second time.
        quality.record(peer, 1, 0, Duration::from_millis(50), 900 * SEC);
        let after = quality.peer(&peer).unwrap().evidence;
        assert!((after - 50_001.0).abs() < 50.0, "{after}");
        // A sample hours ahead on one path, then one near zero on another
        // (a restarted clock): neither changes the other entry.
        let before = quality.peer(&other).unwrap().evidence;
        quality.record(peer, 10, 0, Duration::from_millis(50), 36_000 * SEC);
        quality.record(addr(3), 10, 0, Duration::from_millis(50), SEC);
        assert_eq!(quality.peer(&other).unwrap().evidence, before);
    }

    /// Losses a tick declares beyond its own sends belong to packets sent
    /// earlier: after a queued burst that was left out, they are left out
    /// too, whether the tick sends nothing or a few keepalives; after a
    /// counted tick, they count. Losses up to the tick's own sends count
    /// either way (module docs).
    #[test]
    fn losses_declared_after_an_excluded_burst_are_left_out() {
        let run = |queued_burst: bool, then_sent: u64| {
            let quality = LinkQuality::new();
            let peer = addr(1);
            quality.record(peer, 2_000, 0, Duration::from_millis(50), 0);
            let rtt = if queued_burst { 150 } else { 50 };
            quality.record(peer, 1_000, 0, Duration::from_millis(rtt), 2 * SEC);
            quality.record(peer, then_sent, 100, Duration::from_millis(50), 4 * SEC);
            quality.peer(&peer).unwrap()
        };
        for then_sent in [0, 5] {
            let excluded = run(true, then_sent);
            assert!(excluded.loss < 0.005, "{then_sent}: {excluded:?}");
            let counted = run(false, then_sent);
            assert!(counted.loss > LOSSY_ENTER, "{then_sent}: {counted:?}");
        }
        // A busy next tick: its 100 losses are within its own 500 sends.
        let busy = run(true, 500);
        assert!(busy.loss > LOSSY_ENTER, "{busy:?}");
    }

    /// A final report stamped with an earlier tick, arriving after idle
    /// passes, does not make the next sample decay the idle time again.
    #[test]
    fn a_stale_report_after_idle_ageing_does_not_decay_twice() {
        let quality = LinkQuality::new();
        let peer = addr(1);
        quality.record(peer, 100_000, 0, Duration::from_millis(50), 0);
        quality.age_idle(Duration::from_secs(60)); // sampled: untouched
        quality.age_idle(Duration::from_secs(900));
        quality.age_idle(Duration::from_secs(900));
        // Two half-lives of idle ageing.
        let quartered = quality.peer(&peer).unwrap().evidence;
        assert!((quartered - 25_000.0).abs() < 50.0, "{quartered}");
        // The final report, stamped with the last tick before the gap.
        quality.record(peer, 0, 0, Duration::from_millis(50), 0);
        // The peer is back on the same clock 1860 s after its last sample:
        // the gap is already decayed but for the 60 s pass it skipped.
        quality.record(peer, 0, 0, Duration::from_millis(50), 1_860 * SEC);
        let after = quality.peer(&peer).unwrap().evidence;
        let expected = 25_000.0 * 0.5f64.powf(60.0 / 900.0);
        assert!((after - expected).abs() < 50.0, "{after} vs {expected}");

        // A sample that uses only part of the idle time leaves the rest.
        let quality = LinkQuality::new();
        quality.record(peer, 100_000, 0, Duration::from_millis(50), 0);
        quality.age_idle(Duration::from_secs(60)); // sampled: untouched
        quality.age_idle(Duration::from_secs(1_800));
        quality.record(peer, 0, 0, Duration::from_millis(50), 900 * SEC);
        let quartered = quality.peer(&peer).unwrap().evidence;
        assert!((quartered - 25_000.0).abs() < 50.0, "{quartered}");
        // 2,460 s since the first sample, 1,800 of it already decayed.
        quality.record(peer, 0, 0, Duration::from_millis(50), 2_460 * SEC);
        let after = quality.peer(&peer).unwrap().evidence;
        let expected = 25_000.0 * 0.5f64.powf(660.0 / 900.0);
        assert!((after - expected).abs() < 50.0, "{after} vs {expected}");
    }

    /// The verdict needs recent loss: windows older than PERSISTENCE are
    /// forgotten, and a path silent for PERSISTENCE of ring time loses its
    /// verdict.
    #[test]
    fn a_lossy_verdict_needs_recent_loss() {
        let links: Vec<SocketAddr> = (1..=6).map(addr).collect();
        let setup = || {
            let quality = LinkQuality::new();
            let until = 2 * PERSISTENCE.as_nanos() as u64;
            for link in &links[1..] {
                record_steady(&quality, *link, 2, 0, until);
            }
            record_steady(&quality, links[0], 30, 0, until);
            assert_eq!(quality.view(&links).persistently_lossy(), vec![links[0]]);
            (quality, until)
        };
        // A transfer of a few minutes that lost packets in three windows,
        // then only keepalives on the same path: the estimate stays over the
        // line (decay keeps the ratio), but its windows go stale.
        let quality = LinkQuality::new();
        let mut at = 0;
        while at < 300 * SEC {
            quality.record(links[0], 500, 25, Duration::from_millis(50), at);
            for link in &links[1..] {
                quality.record(*link, 500, 1, Duration::from_millis(50), at);
            }
            at += 2 * SEC;
        }
        while at < 1_500 * SEC {
            quality.record(links[0], 5, 0, Duration::from_millis(50), at);
            for link in &links[1..] {
                quality.record(*link, 500, 1, Duration::from_millis(50), at);
            }
            at += 2 * SEC;
        }
        let quiet = quality.peer(&links[0]).unwrap();
        assert!(quiet.loss >= LOSSY_EXIT, "{quiet:?}");
        assert!(quiet.lossy_observed >= PERSISTENCE, "{quiet:?}");
        assert!(
            quality.view(&links).persistently_lossy().is_empty(),
            "{quiet:?}"
        );
        // A lossy window every 10 minutes never adds up to three, through
        // `record`: 50-packet ticks losing 5% keep the estimate over the line
        // without counting a window (under MIN_WINDOW_TICK_PACKETS), and one
        // 200-packet tick every 10 minutes counts one.
        let quality = LinkQuality::new();
        let mut at = 0;
        let mut tick = 0u64;
        let mut most_windows = 0;
        while at < 2_700 * SEC {
            let (sent, lost) = if tick % 300 == 150 {
                (200, 10)
            } else {
                (50, 3)
            };
            quality.record(links[0], sent, lost, Duration::from_millis(50), at);
            most_windows = most_windows.max(quality.peer(&links[0]).unwrap().lossy_intervals);
            for link in &links[1..] {
                quality.record(*link, 500, 1, Duration::from_millis(50), at);
            }
            at += 2 * SEC;
            tick += 1;
        }
        let chained = quality.peer(&links[0]).unwrap();
        assert!(chained.lossy_observed >= PERSISTENCE, "{chained:?}");
        assert_eq!(most_windows, 1, "{chained:?}");
        assert!(quality.view(&links).persistently_lossy().is_empty());
        // Windows counted in order, then a late sample stamped in an earlier
        // one: it adds nothing.
        let (quality, until) = setup();
        let mut entry = *quality.peers.get(&links[0]).unwrap();
        entry.lossy_intervals = 0;
        entry.last_lossy_interval = None;
        let window = LOSSY_INTERVAL.as_nanos() as u64;
        entry.count_lossy_interval(window);
        entry.count_lossy_interval(2 * window);
        entry.count_lossy_interval(window + 1);
        entry.count_lossy_interval(2 * window + 1);
        assert_eq!(entry.lossy_intervals, 2);
        // The same chain when each lossy tick is the first sample in its
        // window, so `record` must forget before it counts.
        let sparse = LinkQuality::new();
        // One large lossy tick gives the verdict its evidence and counts
        // window 0.
        sparse.record(links[0], 2_000, 60, Duration::from_millis(50), 0);
        for k in 0..4u64 {
            sparse.record(
                links[0],
                200,
                10,
                Duration::from_millis(50),
                (k + 1) * PERSISTENCE.as_nanos() as u64,
            );
            let loss = sparse.peer(&links[0]).unwrap();
            assert_eq!(loss.lossy_intervals, 1, "{k}: {loss:?}");
        }
        // Silent for PERSISTENCE of ring time: no verdict, while its evidence
        // (still above the bar) would keep it priced.
        let mut at = until;
        // Eleven passes: the first skips the entry, sampled since the last.
        for _ in 0..11 {
            at += 60 * SEC;
            for link in &links[1..] {
                quality.record(*link, 30_000, 60, Duration::from_millis(50), at);
            }
            quality.age_idle(Duration::from_secs(60));
        }
        assert!(quality.priced(&links[0]).is_some());
        assert!(quality.view(&links).persistently_lossy().is_empty());
    }

    /// Eviction drops the entries longest without a sample in ring time,
    /// whatever their transport timestamps say; among entries equally idle,
    /// those with the least evidence.
    #[test]
    fn eviction_follows_ring_time_without_a_sample() {
        let quality = LinkQuality::for_max_connections(1);
        let cap = quality.cap;
        // The quiet half carries the LATEST transport timestamps.
        for i in 0..cap / 2 {
            quality.record(
                addr(i as u16 + 1),
                10,
                0,
                Duration::from_millis(50),
                1_000 * SEC,
            );
        }
        quality.age_idle(Duration::from_secs(60));
        quality.age_idle(Duration::from_secs(60));
        for i in cap / 2..cap {
            quality.record(addr(i as u16 + 1), 10, 0, Duration::from_millis(50), SEC);
        }
        quality.record(addr(cap as u16 + 1), 10, 0, Duration::from_millis(50), SEC);
        let evicted: Vec<u16> = (1..=cap as u16)
            .filter(|i| quality.peer(&addr(*i)).is_none())
            .collect();
        assert_eq!(evicted.len(), cap / 16, "{evicted:?}");
        assert!(
            evicted.iter().all(|i| (*i as usize) <= cap / 2),
            "{evicted:?}"
        );

        // All sampled since the last pass: exactly the sixteen least
        // measured go, whatever the map's iteration order (a random pick of
        // sixteen would keep all 240 measured ones with odds of about 1 in
        // 10^25).
        let quality = LinkQuality::for_max_connections(1);
        let thin = cap / 16;
        for port in 1..=thin as u16 {
            quality.record(addr(port), 1, 0, Duration::from_millis(50), SEC);
        }
        let measured: Vec<SocketAddr> = (thin as u16 + 1..=cap as u16).map(addr).collect();
        for link in &measured {
            quality.record(*link, 50_000, 0, Duration::from_millis(50), SEC);
        }
        quality.record(addr(cap as u16 + 1), 1, 0, Duration::from_millis(50), SEC);
        assert!(measured.iter().all(|link| quality.peer(link).is_some()));
        assert!((1..=thin as u16).all(|port| quality.peer(&addr(port)).is_none()));
    }

    /// Every counter and view field reaches its own snapshot field.
    #[test]
    fn the_snapshot_carries_each_counter_in_its_own_field() {
        let quality = LinkQuality::new();
        let d = &quality.decisions;
        d.lossy_victims.store(11, Ordering::Relaxed);
        d.queue_ticks_excluded.store(12, Ordering::Relaxed);
        d.evicted.store(13, Ordering::Relaxed);
        d.priced_decisions.store(14, Ordering::Relaxed);
        d.loss_changed_picks.store(15, Ordering::Relaxed);
        let links: Vec<SocketAddr> = (1..=6).map(addr).collect();
        let until = 2 * PERSISTENCE.as_nanos() as u64;
        record_steady(&quality, links[0], 60, 0, until);
        for link in &links[1..5] {
            record_steady(&quality, *link, 2, 0, until);
        }
        // One link under the evidence bar.
        quality.record(links[5], 400, 0, Duration::from_millis(50), until);
        let view = quality.view(&links);
        let mut snapshot = crate::router::Router::new(&[]).snapshot();
        quality.fill_snapshot(&view, &mut snapshot);
        assert_eq!(snapshot.link_loss_victims_total, Some(11));
        assert_eq!(snapshot.link_loss_queue_ticks_excluded_total, Some(12));
        assert_eq!(snapshot.link_loss_evicted_total, Some(13));
        assert_eq!(snapshot.link_loss_priced_decisions_total, Some(14));
        assert_eq!(snapshot.link_loss_changed_picks_total, Some(15));
        assert_eq!(snapshot.link_loss_measured_links, Some(5));
        assert_eq!(snapshot.link_loss_below_bar_links, Some(1));
        assert_eq!(snapshot.link_loss_lossy_links, Some(1));
        assert_eq!(snapshot.link_loss_persistently_lossy_links, Some(1));
        assert_eq!(snapshot.link_loss_common_mode, Some(0));
        assert_eq!(snapshot.link_loss_links_ge_5pct, Some(1));
        assert_eq!(snapshot.link_loss_links_lt_0_5pct, Some(4));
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
        assert_eq!(view.lossy, vec![links[0]], "lossy, but not acted on");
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
        assert_eq!(three.lossy, vec![links[0]]);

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

    /// The table holds [`TRACKED_PEERS_PER_CONNECTION`] entries per
    /// connection the node may hold, never fewer than [`MIN_TRACKED_PEERS`];
    /// past that the entries longest without a sample go, and are counted.
    #[test]
    fn the_table_is_bounded_by_max_connections_and_evictions_are_counted() {
        assert_eq!(LinkQuality::for_max_connections(200).cap, 3_200);
        assert_eq!(LinkQuality::for_max_connections(64).cap, 1_024);
        assert_eq!(LinkQuality::for_max_connections(5).cap, MIN_TRACKED_PEERS);
        let quality = LinkQuality::for_max_connections(5);
        let cap = quality.cap as u16;
        for port in 0..(cap + 10) {
            quality.record(addr(port), 1, 0, Duration::ZERO, u64::from(port));
        }
        assert!(quality.len() <= quality.cap);
        // The newest survive (which go first: eviction_follows_ring_time_without_a_sample).
        assert!(quality.peer(&addr(cap + 9)).is_some());
        let evicted = quality.decisions.evicted.load(Ordering::Relaxed);
        assert_eq!(evicted as usize, quality.cap / 16, "one batch");
    }

    /// Links with an estimate but less evidence than the bar are reported as
    /// such, so "no loss" can be told from "not enough evidence yet".
    #[test]
    fn links_below_the_evidence_bar_are_counted() {
        let quality = LinkQuality::new();
        quality.record(addr(1), 300, 0, Duration::from_millis(50), 0);
        quality.record(addr(2), 2_000, 0, Duration::from_millis(50), 0);
        let view = quality.view(&[addr(1), addr(2), addr(3)]);
        assert_eq!(view.measured.len(), 1);
        assert_eq!(view.below_bar, 1, "addr(3) has no estimate at all");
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
