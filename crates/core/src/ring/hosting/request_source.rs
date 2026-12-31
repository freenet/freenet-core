//! Which host a forwarded request came from, and how much each one may teach
//! the hosting estimators.
//!
//! The estimators in [`super::estimators`] learn from passing traffic. They
//! should describe what the network as a whole asks for, so each requesting host
//! contributes a bounded share: [`new_outcome_sample_limiter`] bounds its
//! forwarded-GET outcome samples, and [`RecentTransitSources`] counts its reads
//! of one contract once per [`TRANSIT_READ_WINDOW`].
//!
//! The requesting host is the peer that sent the request to this node, which may
//! be relaying for others; a relay cannot see who asked first. So a contract's
//! transit read rate measures how many neighbours ask for it, and how regularly,
//! rather than how many GETs pass.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::time::Instant;

use crate::ring::connection_manager::JoinerSource;
use crate::ring::resync_rate_limit::TokenBucketLimiter;
use crate::util::time_source::DynTimeSource;

/// Outcome samples one source may contribute at once.
///
/// The estimator forgets by sample count, over about 1,000 samples, so this is
/// about 1% of what a busy node remembers. It is also below
/// `MIN_ALT_RETRIEVABILITY_SAMPLES`, so on a node that has just started one host
/// cannot replace the cold-start curve at once.
pub(crate) const OUTCOME_SAMPLE_BURST: f64 = 10.0;

/// Interval at which a source earns one more outcome sample.
///
/// Two gateways with about 230 ring peers each recorded about 60 samples a
/// minute (Dec 2026), or one per peer every four minutes, so an average peer
/// stays well under this.
pub(crate) const OUTCOME_SAMPLE_REFILL_INTERVAL: Duration = Duration::from_secs(60);

/// Sources tracked by the outcome-sample limiter. A source is a connected peer's
/// host, so this is far above what a node sees. Samples from a source that does
/// not fit are skipped (and counted): evicting an entry instead would give its
/// host a fresh burst.
const MAX_TRACKED_SOURCES: usize = 4096;

/// How long one source's further reads of a contract are not counted again in
/// the contract's read rate.
pub(crate) const TRANSIT_READ_WINDOW: Duration = Duration::from_secs(60 * 60);

/// Sources counted per contract in each [`TRANSIT_READ_WINDOW`]. Reads from
/// further sources are not counted, which bounds both the list and the rate: a
/// contract at this limit already ranks far above an ordinary one.
pub(crate) const MAX_TRANSIT_SOURCES_PER_WINDOW: usize = 32;

/// The host a request came from: an IPv4 address or an IPv6 /48.
///
/// A loopback address is kept with its port, because local test networks run
/// every node on one such address.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RequestSource(SourceKey);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum SourceKey {
    Host(JoinerSource),
    Loopback(SocketAddr),
}

impl RequestSource {
    pub(crate) fn of(addr: SocketAddr) -> Self {
        if addr.ip().to_canonical().is_loopback() {
            Self(SourceKey::Loopback(addr))
        } else {
            Self(SourceKey::Host(JoinerSource::of(addr)))
        }
    }
}

pub(super) fn new_outcome_sample_limiter(
    time_source: DynTimeSource,
) -> TokenBucketLimiter<RequestSource> {
    TokenBucketLimiter::new(
        time_source,
        OUTCOME_SAMPLE_BURST,
        OUTCOME_SAMPLE_REFILL_INTERVAL,
        MAX_TRACKED_SOURCES,
    )
}

/// The sources whose reads of one hosted contract were counted in the last
/// [`TRANSIT_READ_WINDOW`], oldest first.
#[derive(Debug, Clone, Default)]
pub struct RecentTransitSources(Vec<(RequestSource, Instant)>);

impl RecentTransitSources {
    /// Whether a read from `source` at `now` counts, recording it if so.
    pub(super) fn count(&mut self, source: RequestSource, now: Instant) -> bool {
        self.0
            .retain(|(_, at)| now.saturating_duration_since(*at) < TRANSIT_READ_WINDOW);
        if self.0.len() >= MAX_TRANSIT_SOURCES_PER_WINDOW
            || self.0.iter().any(|(counted, _)| *counted == source)
        {
            return false;
        }
        self.0.push((source, now));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(addr: &str) -> RequestSource {
        RequestSource::of(addr.parse().unwrap())
    }

    #[test]
    fn a_source_is_a_host_not_a_port() {
        assert_eq!(source("203.0.113.7:1000"), source("203.0.113.7:2000"));
        assert_eq!(source("203.0.113.7:1000"), source("[::ffff:203.0.113.7]:9"));
        assert_ne!(source("203.0.113.7:1000"), source("203.0.113.8:1000"));
        assert_eq!(source("[2001:db8:1:a::1]:1"), source("[2001:db8:1:b::2]:2"));
        assert_ne!(source("[2001:db8:1::1]:1"), source("[2001:db8:2::1]:1"));
    }

    /// Local test networks run every node on one loopback address.
    #[test]
    fn loopback_sources_are_told_apart_by_port() {
        assert_ne!(source("127.0.0.1:1000"), source("127.0.0.1:2000"));
        assert_ne!(source("[::1]:1000"), source("[::1]:2000"));
    }

    #[test]
    fn sources_per_window_are_bounded_and_expire() {
        let start = Instant::now();
        let mut recent = RecentTransitSources::default();
        for i in 0..MAX_TRANSIT_SOURCES_PER_WINDOW {
            assert!(recent.count(source(&format!("203.0.113.{i}:1")), start));
        }
        assert!(!recent.count(source("198.51.100.1:1"), start));
        assert_eq!(recent.0.len(), MAX_TRANSIT_SOURCES_PER_WINDOW);

        assert!(recent.count(source("198.51.100.1:1"), start + TRANSIT_READ_WINDOW));
        assert_eq!(recent.0.len(), 1);
    }
}
