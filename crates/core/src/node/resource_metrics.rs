//! Node self-resource-utilization sampling for the internal telemetry path.
//!
//! Foundational piece (A1) of the demand-driven hosting redesign
//! (freenet/freenet-core#4642 — see `docs/design/hosting-eviction.md`). The
//! capability-relative hosting budget and its eviction policy (pieces A2/A3)
//! must be validated against a node's REAL scarcest-resource headroom, but the
//! node currently surfaces no resource-utilization metrics at all. This module
//! samples the node's own memory / CPU / bandwidth usage from cheap local
//! sources and exposes it so it can be emitted on the INTERNAL telemetry stream
//! the dashboard consumes.
//!
//! Scope guard (#4642 A1): this is deliberately NOT on the client-facing wire
//! protocol. It must never be added to `SystemMetrics`, `HostResponse`, or any
//! other `freenet-stdlib` bincode type — doing so would be a wire-format break
//! requiring separate coordination. All sampling here reads process-local
//! sources (`/proc`, in-process transport counters); nothing crosses the peer
//! wire.

use crate::transport::TRANSPORT_METRICS;

/// A point-in-time sample of the node's own resource utilization.
///
/// Every field is best-effort: the memory / CPU fields are `Option` because
/// their sources are platform-specific and can fail (CPU time is Linux-only;
/// RSS and the memory limit are read on Linux, macOS and Windows); the
/// bandwidth counters are always available from the in-process transport
/// metrics.
///
/// Serialized to JSON for the telemetry stream (`resource_utilization` event).
/// It is NOT a wire-protocol type and must not be embedded in one.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub(crate) struct ResourceUtilization {
    /// Resident set size (bytes): the node process's current physical-memory
    /// footprint, from `wasm_runtime::read_own_rss_bytes` (Linux, macOS,
    /// Windows). `None` on other platforms or if the read fails.
    pub memory_rss_bytes: Option<u64>,
    /// Memory ceiling the node may use (bytes): `min(host RAM, cgroup limit)`.
    /// This is the SAME source that sizes the module cache and (piece A2) the
    /// hosting budget — [`crate::wasm_runtime::read_total_ram_bytes`] — so the
    /// dashboard can compute real headroom (`rss / limit`). `None` if it can't
    /// be determined (e.g. non-unix).
    pub memory_limit_bytes: Option<u64>,
    /// Cumulative process CPU time (user + system) in seconds since start.
    /// `None` off Linux or if `/proc/self/stat` is unreadable. Deltas between
    /// samples give CPU utilization; the raw counter is monotonic.
    pub cpu_time_seconds: Option<f64>,
    /// Cumulative bytes sent at the UDP socket layer since start (never reset).
    pub cumulative_bytes_sent: u64,
    /// Cumulative bytes received at the UDP socket layer since start (never
    /// reset).
    pub cumulative_bytes_received: u64,
    /// QUIC upgrade paths active now (shadow mode), sampled with the RSS so
    /// the two can be regressed against each other for a per-path cost.
    pub quic_paths_active: u64,
    /// Cumulative delegate secret reads (and key-list reads) that failed to
    /// authenticate a blob that IS present, since start. The delegate sees
    /// these as "absent" (#6323), so a node with a mismatched
    /// key-encryption-key shows a non-zero value here and nowhere else
    /// (#6368). Aggregate only; nothing identifies a secret.
    ///
    /// Counts reads, not blobs. It also includes a key registry with a
    /// malformed header (`InvalidData`, indistinguishable from an AEAD
    /// failure) and a user-scope read made with a wrong `dek_secret`.
    /// `list_secrets_len` followed by `list_secrets` reads the registry twice,
    /// so one corrupt registry can count twice per enumeration.
    pub secret_read_auth_failures: u64,
    /// Cumulative delegate secret reads that failed with an I/O error other
    /// than not-found, since start. Separate from the authentication count so
    /// a key mismatch can be told apart from disk trouble.
    pub secret_read_io_failures: u64,
    /// Distinct delegates behind the two counts above (saturates at a fixed
    /// bound).
    pub secret_delegates_with_failures: u32,
    /// True when the node KEK did not match `secrets_dir/kek_check` at startup
    /// (#6368): delegate secrets were written under another KEK, read as
    /// absent, and every change to them is refused.
    pub secrets_kek_mismatch: bool,
    /// Cumulative delegate secret changes refused because of that mismatch.
    pub secret_writes_refused_kek_mismatch: u64,
    /// Cumulative secret writes refused because the blob already at the key
    /// does not authenticate (#6323); the data is kept, so it is not lost.
    pub secret_overwrites_refused_unauthenticated: u64,
}

impl ResourceUtilization {
    /// Serialize to a JSON value for the `resource_utilization` telemetry
    /// event. Infallible: a serialization failure (should never happen for
    /// this plain struct) degrades to `Value::Null` rather than panicking.
    pub(crate) fn to_telemetry_value(&self) -> serde_json::Value {
        serde_json::to_value(self).unwrap_or(serde_json::Value::Null)
    }
}

/// What the process's global allocator says about its own memory.
///
/// Only the program knows which allocator it installed, so the `freenet` binary
/// supplies the reader ([`set_allocator_stats_source`]); a field its allocator
/// cannot report is `None`, never 0.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AllocatorStats {
    /// Bytes in live allocations (jemalloc `stats.allocated`).
    pub allocated_bytes: Option<u64>,
    /// Bytes in pages that hold at least one live allocation (jemalloc
    /// `stats.active`). The excess over `allocated_bytes` is fragmentation.
    pub active_bytes: Option<u64>,
    /// Bytes the allocator keeps physically resident (jemalloc
    /// `stats.resident`). The excess over `active_bytes` is mostly freed pages
    /// not yet returned to the OS, plus the allocator's metadata.
    pub resident_bytes: Option<u64>,
}

type AllocatorStatsSource = std::sync::OnceLock<fn() -> AllocatorStats>;

static ALLOCATOR_STATS_SOURCE: AllocatorStatsSource = AllocatorStatsSource::new();

/// Tell the library how to read the global allocator's statistics, for the
/// `allocator_*` gauges of `router_snapshot`. Without a source they stay
/// absent. The first call wins.
pub fn set_allocator_stats_source(source: fn() -> AllocatorStats) {
    if ALLOCATOR_STATS_SOURCE.set(source).is_err() {
        tracing::debug!("allocator stats source was already set");
    }
}

/// Fill the allocator and anonymous-memory gauges of a router snapshot.
///
/// Anonymous memory the allocator does not account for (thread stacks, WASM
/// memories, compiled modules) is about `process_anon_rss_bytes` minus the
/// allocator's resident bytes, so both are read at the same moment. Swapped-out
/// pages count in the latter only.
pub(crate) fn fill_router_snapshot(snapshot: &mut crate::router::RouterSnapshotInfo) {
    fill_memory_gauges(
        snapshot,
        read_allocator_stats(&ALLOCATOR_STATS_SOURCE),
        crate::wasm_runtime::read_own_anon_rss_bytes(),
    );
}

/// The all-absent default when the program registered no source.
fn read_allocator_stats(source: &AllocatorStatsSource) -> AllocatorStats {
    source.get().map(|read| read()).unwrap_or_default()
}

fn fill_memory_gauges(
    snapshot: &mut crate::router::RouterSnapshotInfo,
    allocator: AllocatorStats,
    anon_rss: Option<usize>,
) {
    let AllocatorStats {
        allocated_bytes,
        active_bytes,
        resident_bytes,
    } = allocator;
    snapshot.allocator_allocated_bytes = allocated_bytes;
    snapshot.allocator_active_bytes = active_bytes;
    snapshot.allocator_resident_bytes = resident_bytes;
    snapshot.process_anon_rss_bytes = anon_rss.map(|bytes| bytes as u64);
}

/// Sample the node's current resource utilization from cheap local sources.
///
/// Reads RSS via [`crate::wasm_runtime::read_own_rss_bytes`], `/proc/self/stat` (CPU time),
/// [`crate::wasm_runtime::read_total_ram_bytes`] (memory ceiling) and the
/// in-process [`TRANSPORT_METRICS`] cumulative byte counters. Never blocks on
/// the network and never panics.
pub(crate) fn sample() -> ResourceUtilization {
    sample_from(
        &TRANSPORT_METRICS,
        &crate::wasm_runtime::SECRET_READ_FAILURES,
    )
}

fn sample_from(
    transport: &crate::transport::metrics::TransportMetrics,
    secret_failures: &crate::wasm_runtime::SecretReadFailures,
) -> ResourceUtilization {
    ResourceUtilization {
        memory_rss_bytes: rss_bytes(),
        memory_limit_bytes: crate::wasm_runtime::read_total_ram_bytes().map(|v| v as u64),
        cpu_time_seconds: cpu_time_seconds(),
        cumulative_bytes_sent: transport.cumulative_bytes_sent(),
        cumulative_bytes_received: transport.cumulative_bytes_received(),
        quic_paths_active: transport.quic_paths_active(),
        secret_read_auth_failures: secret_failures.auth_total(),
        secret_read_io_failures: secret_failures.io_total(),
        secret_delegates_with_failures: secret_failures.delegates_affected(),
        secrets_kek_mismatch: crate::wasm_runtime::kek_mismatch_detected(),
        secret_writes_refused_kek_mismatch: crate::wasm_runtime::refused_under_kek_mismatch(),
        secret_overwrites_refused_unauthenticated:
            crate::wasm_runtime::refused_unauthenticated_overwrites(),
    }
}

/// Returns the process RSS (Resident Set Size) in bytes on Linux, macOS and
/// Windows, via the shared reader `wasm_runtime::read_own_rss_bytes`. `None`
/// on other platforms or if the read fails. Before #5647 this was a
/// Linux-only `/proc/self/statm` reader duplicating that one, so macOS and
/// Windows nodes reported no RSS at all.
pub(crate) fn rss_bytes() -> Option<u64> {
    crate::wasm_runtime::read_own_rss_bytes().map(|b| b as u64)
}

/// Returns cumulative process CPU time (user + system) in seconds by reading
/// `/proc/self/stat`. Returns `None` on non-Linux platforms or if the read /
/// parse fails.
pub(crate) fn cpu_time_seconds() -> Option<f64> {
    #[cfg(target_os = "linux")]
    {
        let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
        let ticks = parse_proc_stat_cpu_ticks(&stat)?;
        // SAFETY: `sysconf(_SC_CLK_TCK)` is a POSIX-defined, signal-safe call
        // reading a system constant; no preconditions, no pointers.
        let clk_tck = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        if clk_tck > 0 {
            Some(ticks as f64 / clk_tck as f64)
        } else {
            None
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Pure parse of `utime + stime` (CPU ticks) from `/proc/self/stat` contents.
///
/// The `comm` field (field 2) is wrapped in parentheses and may itself contain
/// spaces and `)` characters, so the reliable anchor is the LAST `)` in the
/// line: after it, whitespace-separated fields resume at field 3 (`state`).
/// `utime` is field 14 and `stime` field 15 (1-indexed), i.e. the 12th and
/// 13th tokens after the last `)`.
#[cfg(target_os = "linux")]
fn parse_proc_stat_cpu_ticks(stat: &str) -> Option<u64> {
    let after_comm = stat.rsplit_once(')').map(|(_, rest)| rest.trim_start())?;
    let mut fields = after_comm.split_whitespace();
    // Field 3 (state) is index 0 here, so utime (field 14) is index 11.
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    Some(utime + stime)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The sampler populates the memory and CPU axes on Linux (CI + prod) and
    /// always populates the bandwidth counters. This is the piece-A1 guarantee:
    /// a node's resource headroom is observable rather than absent.
    #[test]
    fn sample_populates_resource_axes() {
        let sample = sample();

        // Bandwidth counters are always available (in-process, all platforms).
        // They are cumulative u64s; asserting the type is populated is enough
        // (a fresh test node may legitimately have sent zero bytes).
        let _ = sample.cumulative_bytes_sent;
        let _ = sample.cumulative_bytes_received;

        #[cfg(target_os = "linux")]
        {
            assert!(
                sample.memory_rss_bytes.is_some_and(|rss| rss > 0),
                "RSS must be sampled and non-zero on Linux, got {:?}",
                sample.memory_rss_bytes
            );
            assert!(
                sample.memory_limit_bytes.is_some_and(|limit| limit > 0),
                "memory limit (min RAM/cgroup) must be sampled on Linux, got {:?}",
                sample.memory_limit_bytes
            );
            assert!(
                sample.cpu_time_seconds.is_some_and(|cpu| cpu >= 0.0),
                "CPU time must be sampled on Linux, got {:?}",
                sample.cpu_time_seconds
            );
        }
    }

    /// Each memory gauge lands in its own snapshot field.
    #[test]
    fn memory_gauges_fill_the_router_snapshot() {
        let mut snapshot = crate::router::Router::new(&[]).snapshot();
        let stats = AllocatorStats {
            allocated_bytes: Some(1),
            active_bytes: Some(2),
            resident_bytes: Some(3),
        };
        fill_memory_gauges(&mut snapshot, stats, Some(4));
        assert_eq!(snapshot.allocator_allocated_bytes, Some(1));
        assert_eq!(snapshot.allocator_active_bytes, Some(2));
        assert_eq!(snapshot.allocator_resident_bytes, Some(3));
        assert_eq!(snapshot.process_anon_rss_bytes, Some(4));
    }

    /// A program that registered no source reports the gauges absent, not 0.
    /// Uses its own source, since the process-wide one is shared with other
    /// tests.
    #[test]
    fn allocator_stats_come_from_the_registered_source() {
        let source = AllocatorStatsSource::new();
        assert_eq!(read_allocator_stats(&source), AllocatorStats::default());

        let stats = || AllocatorStats {
            allocated_bytes: Some(11),
            ..Default::default()
        };
        source.set(stats).expect("first registration");
        assert_eq!(read_allocator_stats(&source), stats());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn router_snapshot_reports_anonymous_memory() {
        let mut snapshot = crate::router::Router::new(&[]).snapshot();
        fill_router_snapshot(&mut snapshot);
        assert!(snapshot.process_anon_rss_bytes.is_some_and(|b| b > 0));
    }

    /// Pin: the snapshot task fills the gauges before it logs and emits them,
    /// and its log line prints them. Operators read the log on nodes that do
    /// not send telemetry. Lines are matched whole, so a commented-out one does
    /// not count.
    #[test]
    fn router_snapshot_task_reports_the_memory_gauges() {
        let ring = include_str!("../ring.rs");
        let start = ring
            .find("\n    async fn emit_router_snapshot_telemetry(")
            .expect("snapshot task");
        let task = &ring[start + 1..];
        let task = &task[..task.find("\n    }\n").expect("end of the snapshot task")];
        let line = |want: &str| {
            task.lines()
                .position(|l| l.trim() == want)
                .unwrap_or_else(|| panic!("the snapshot task has no line `{want}`"))
        };
        let fill = line("crate::node::resource_metrics::fill_router_snapshot(&mut snapshot);");
        let log_end = line("\"router_snapshot\"");
        for field in [
            "allocator_allocated_bytes",
            "allocator_active_bytes",
            "allocator_resident_bytes",
            "process_anon_rss_bytes",
        ] {
            let logged = line(&format!("{field} = ?snapshot.{field},"));
            assert!(fill < logged && logged < log_end, "{field}");
        }
        assert!(
            fill < line("if let Some(event) = NetEventLog::router_snapshot(&ring, snapshot) {")
        );
    }

    /// Secret read failures reach the `resource_utilization` event payload.
    /// Uses its own tracker, since the process-wide one is shared with other
    /// tests.
    #[test]
    fn telemetry_value_carries_secret_read_failures() {
        use crate::wasm_runtime::{FailureKind, SecretReadFailures};
        let metrics = crate::transport::metrics::TransportMetrics::new();
        let failures = SecretReadFailures::new();
        let value = sample_from(&metrics, &failures).to_telemetry_value();
        assert_eq!(value["secret_read_auth_failures"], 0);
        assert_eq!(value["secret_read_io_failures"], 0);
        assert_eq!(value["secret_delegates_with_failures"], 0);

        let now = std::time::Instant::now();
        failures.record(now, "delegate-a", "blob-1", FailureKind::Auth);
        failures.record(now, "delegate-a", "blob-1", FailureKind::Auth);
        failures.record(now, "delegate-b", "blob-2", FailureKind::Io);
        let value = sample_from(&metrics, &failures).to_telemetry_value();
        assert_eq!(value["secret_read_auth_failures"], 2);
        assert_eq!(value["secret_read_io_failures"], 1);
        assert_eq!(value["secret_delegates_with_failures"], 2);
    }

    /// `sample()` reads the PROCESS-WIDE tracker. The tracker is shared with
    /// parallel tests, so this asserts a delta of at least what it records.
    #[test]
    fn sample_reports_the_process_wide_secret_read_failures() {
        use crate::wasm_runtime::{FailureKind, SECRET_READ_FAILURES};
        let before = sample();
        let now = std::time::Instant::now();
        SECRET_READ_FAILURES.record(now, "sample-wiring-delegate", "b1", FailureKind::Auth);
        SECRET_READ_FAILURES.record(now, "sample-wiring-delegate", "b2", FailureKind::Auth);
        SECRET_READ_FAILURES.record(now, "sample-wiring-delegate", "b3", FailureKind::Io);
        let after = sample();
        assert!(after.secret_read_auth_failures >= before.secret_read_auth_failures + 2);
        assert!(after.secret_read_io_failures > before.secret_read_io_failures);
        assert!(after.secret_delegates_with_failures >= 1);
    }

    /// The sample reports the transport's active QUIC path count. Uses its own
    /// metrics, since the process-wide ones are shared with other tests.
    #[test]
    fn sample_reports_the_active_quic_path_count() {
        let metrics = crate::transport::metrics::TransportMetrics::new();
        let remote: std::net::SocketAddr = "10.0.0.1:1".parse().unwrap();
        assert_eq!(
            sample_from(&metrics, &Default::default()).quic_paths_active,
            0
        );
        metrics.quic_path_attempting(remote);
        metrics.quic_path_activated(remote);
        assert_eq!(
            sample_from(&metrics, &Default::default()).quic_paths_active,
            1
        );
        metrics.quic_path_left(true, remote);
        assert_eq!(
            sample_from(&metrics, &Default::default()).quic_paths_active,
            0
        );
    }

    /// The telemetry JSON carries every axis as a populated key, so the
    /// dashboard sees non-absent fields it can chart. Guards against the field
    /// silently dropping out of the serialized event.
    #[test]
    fn telemetry_value_contains_all_axes() {
        let value = sample().to_telemetry_value();
        let obj = value
            .as_object()
            .expect("sample serializes to a JSON object");

        for key in [
            "memory_rss_bytes",
            "memory_limit_bytes",
            "cpu_time_seconds",
            "cumulative_bytes_sent",
            "cumulative_bytes_received",
            "quic_paths_active",
            "secret_read_auth_failures",
            "secret_read_io_failures",
            "secret_delegates_with_failures",
            "secrets_kek_mismatch",
            "secret_writes_refused_kek_mismatch",
            "secret_overwrites_refused_unauthenticated",
        ] {
            assert!(obj.contains_key(key), "telemetry value missing key `{key}`");
        }

        // On Linux the memory/CPU axes must serialize to concrete numbers, not
        // JSON null — i.e. the sample actually resolved them.
        #[cfg(target_os = "linux")]
        {
            assert!(
                obj["memory_rss_bytes"].is_number(),
                "memory_rss_bytes should be a number on Linux, got {}",
                obj["memory_rss_bytes"]
            );
            assert!(
                obj["memory_limit_bytes"].is_number(),
                "memory_limit_bytes should be a number on Linux, got {}",
                obj["memory_limit_bytes"]
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_proc_stat_cpu_ticks_handles_parens_in_comm() {
        // comm = "(freenet)"; utime = field 14 = 100, stime = field 15 = 55.
        let line = "1234 (freenet) S 1 1234 1234 0 -1 4194304 100 0 0 0 \
                    100 55 0 0 20 0 8 0 999 12345 678 rest ignored";
        assert_eq!(parse_proc_stat_cpu_ticks(line), Some(155));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_proc_stat_cpu_ticks_handles_spaces_and_parens_in_comm() {
        // Pathological comm containing a space AND a close-paren; the parser
        // must anchor on the LAST ')', not the first.
        let line = "42 (weird )name) R 1 42 42 0 -1 0 7 3 0 0 \
                    12 8 0 0 20 0 1 0 100 200 300 tail";
        assert_eq!(parse_proc_stat_cpu_ticks(line), Some(20));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_proc_stat_cpu_ticks_rejects_garbage() {
        assert_eq!(parse_proc_stat_cpu_ticks("not a stat line"), None);
        assert_eq!(parse_proc_stat_cpu_ticks(""), None);
    }
}
