use std::{
    collections::HashSet,
    fs::{self, File},
    future::Future,
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, atomic::AtomicBool},
    time::Duration,
};

use directories::ProjectDirs;
use either::Either;
use serde::{Deserialize, Serialize};
use tokio::runtime::Runtime;

use crate::{
    dev_tool::PeerId,
    local_node::OperationMode,
    tracing::tracer::get_log_dir,
    transport::{
        CongestionControlAlgorithm, CongestionControlConfig, TransportKeypair, TransportPublicKey,
    },
};

pub(crate) mod kek;
/// Used by the `freenet` binary's `service report`; not a stable API.
#[doc(hidden)]
pub mod report_redaction;
mod secret;
pub use kek::{
    KEK_SIZE, KekBackend, KekBackendKind, KekError, ensure_kek_loaded, load_from_backend,
    read_backend_marker, replace_backend_marker, resolve_first_start, write_backend_marker,
};
pub use secret::*;

/// Default maximum number of connections for regular (non-gateway) peers.
pub const DEFAULT_MAX_CONNECTIONS: usize = crate::ring::Ring::DEFAULT_MAX_CONNECTIONS;

/// Default node-wide upload cap for regular (non-gateway, non-hosted) peers
/// (#6045): 1 MB/s (8 Mbit/s).
///
/// Leaves the median home peer's p95 one-second burst (~850 KB/s) untouched
/// while preventing multi-connection bursts from saturating a home uplink.
/// Gateways and `--hosted-mode` servers stay uncapped unless explicitly
/// configured, and any node can opt out by setting `total-bandwidth-limit = 0`
/// (or choosing "Unlimited" in the local dashboard).
pub const DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT: usize = 1_000_000;

/// Default maximum number of connections for gateway nodes.
pub const DEFAULT_GATEWAY_MAX_CONNECTIONS: usize =
    crate::ring::Ring::DEFAULT_GATEWAY_MAX_CONNECTIONS;

/// Subdirectory of the config dir holding `freenet local`'s own `config.toml`
/// and `gateways.toml`, so a local run never rewrites the files the network
/// service reads (#6779).
pub const LOCAL_CONFIG_SUBDIR: &str = "local";

/// Prior non-gateway default persisted into `config.toml` by releases `<= 0.2.168`.
/// Skipped when merging `config.toml` for non-gateway peers (unless overridden by
/// CLI/env) so upgrading peers automatically adopt [`DEFAULT_MAX_CONNECTIONS`] (64).
const LEGACY_DEFAULT_MAX_CONNECTIONS: usize = 200;

/// Memory assumed for sizing the QUIC windows when the OS query fails: 1 GiB,
/// the same fallback the caches use.
pub(crate) const QUIC_FALLBACK_TOTAL_RAM: usize = 1024 * 1024 * 1024;
/// Default minimum number of connections for the peer.
pub const DEFAULT_MIN_CONNECTIONS: usize = crate::ring::Ring::DEFAULT_MIN_CONNECTIONS;
/// Default threshold for randomizing potential peers for new connections.
///
/// If the hops left for the operation is above or equal to this threshold
/// (of the total DEFAULT_MAX_HOPS_TO_LIVE), then the next potential peer
/// will be selected randomly. Otherwise the optimal peer will be selected
/// by Freenet custom algorithms.
pub const DEFAULT_RANDOM_PEER_CONN_THRESHOLD: usize = 7;
/// Default maximum number of hops to live for any operation
/// (if it applies, e.g. connect requests).
pub const DEFAULT_MAX_HOPS_TO_LIVE: usize = 10;

/// Default UDP port a gateway listens on.
///
/// Used as the fallback when a gateway address in `gateways.toml` specifies a
/// host without an explicit port. This is a fixed, well-known value (NOT a
/// randomly chosen free port like [`default_network_api_port`]): a gateway we
/// are trying to *reach* must be addressed at its real listening port, and a
/// random local port would make the gateway unreachable (issue #1388).
pub const DEFAULT_GATEWAY_PORT: u16 = 31337;

/// How long an operation (GET, PUT, SUBSCRIBE, etc.) can run before timing out.
pub(crate) const OPERATION_TTL: Duration = Duration::from_secs(60);

/// The OpManager GC stops waiting for an op still in `under_progress` once it
/// is this many `OPERATION_TTL`s old. `ring::live_tx::LIVE_TX_RETENTION` is
/// asserted to stay above it.
pub(crate) const UNDER_PROGRESS_TTL_MULTIPLIER: u64 = 5;

/// Current version of the crate.
pub(crate) const PCK_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Minimum compatible version for range-based version checking.
/// Set at build time via FREENET_MIN_COMPATIBLE_VERSION env var.
/// Defaults to PCK_VERSION (strict match) when not overridden.
pub(crate) const MIN_COMPATIBLE_VERSION: &str = env!("FREENET_MIN_COMPATIBLE_VERSION");

// Initialize the executor once.
static ASYNC_RT: LazyLock<Option<Runtime>> = LazyLock::new(GlobalExecutor::initialize_async_rt);

const DEFAULT_TRANSIENT_BUDGET: usize = 2048;
const DEFAULT_TRANSIENT_TTL_SECS: u64 = 30;
const DEFAULT_EVENT_LOOP_CHANNEL_CAPACITY: usize = 2048;

const QUALIFIER: &str = "";
const ORGANIZATION: &str = "The Freenet Project Inc";
const APPLICATION: &str = "Freenet";

const FREENET_GATEWAYS_INDEX: &str = "https://freenet.org/keys/gateways.toml";

/// Official gateways compiled into the binary as `("host:port", X25519 public
/// key)` (hex or base58; the shipped entries are hex), mirroring [`FREENET_GATEWAYS_INDEX`]. The address is spelled
/// exactly as the index spells it (`hostname = "..."`), because entries are
/// deduplicated against the cached index by [`Address`] equality and
/// `Address::Hostname` never equals the same gateway as `Address::Host`.
///
/// Used only when the remote index was fetched and returned nothing, merged
/// AFTER the on-disk `gateways.toml` cache (the cache wins on an address
/// collision). A successful fetch never consults this list, so the remote index
/// stays authoritative and a gateway is still retired by editing the index.
///
/// Without it, a first boot with the index unreachable refuses to start, and a
/// node holding an old cache never learns a gateway added since. When a gateway
/// is added to the index, add it here too: a list whose entries all share one
/// host does not survive that host's outage.
const FALLBACK_GATEWAYS: &[(&str, &str)] = &[
    (
        "gw1.freenet.org:31337",
        "25836988b1d2449f7971a3c553dc896619a170d9c6ad46e75c2443778d70585a",
    ),
    (
        "gw2.freenet.org:31338",
        "a7e93b2b0f6c353a66a115b618547bcb739353f4640f1431cae91833beaf690c",
    ),
    (
        "gw3.freenet.org:31336",
        "0d4a65d85b0772d46878668ecbad74332aa599dbea947969eb6c99def5adbb62",
    ),
];

#[derive(clap::Parser, Debug, Clone)]
pub struct ConfigArgs {
    /// Node operation mode. Default is network mode.
    #[arg(value_enum, env = "MODE")]
    pub mode: Option<OperationMode>,

    #[command(flatten)]
    pub ws_api: WebsocketApiArgs,

    #[command(flatten)]
    pub network_api: NetworkArgs,

    #[command(flatten)]
    pub secrets: SecretArgs,

    #[arg(long, env = "LOG_LEVEL")]
    pub log_level: Option<tracing::log::LevelFilter>,

    #[command(flatten)]
    pub config_paths: ConfigPathsArgs,

    /// An arbitrary identifier for the node, mostly for debugging or testing purposes.
    #[arg(long, hide = true)]
    pub id: Option<String>,

    /// Show the version of the application.
    #[arg(long, short)]
    pub version: bool,

    /// Maximum number of threads for blocking operations (WASM execution, etc.).
    /// Default: 2x CPU cores, clamped to 4-32.
    #[arg(long, env = "MAX_BLOCKING_THREADS")]
    pub max_blocking_threads: Option<usize>,

    /// Optional cap in bytes for hosted contract state. Once exceeded, the
    /// unified hosting solver sheds the lowest-value unsubscribed contracts
    /// and reclaims their on-disk state. Contract state lives on disk (resident
    /// memory overhead is bounded independently at 1/8 of the host/cgroup
    /// memory limit); WASM code blobs and the compile cache share the disk
    /// budget (`--hosting-disk-pct` of reachable disk up to `--max-hosting-disk`,
    /// default 5 GiB on a desktop peer, 32 GiB on a gateway or hosted server).
    ///
    /// When omitted, state storage tracks available disk headroom directly
    /// (`disk_budget - wasm_bytes - compile_cache_bytes`, up to `--max-hosting-disk`,
    /// eliminating the `#5652` dead-band). Set this explicitly to cap contract
    /// state below the disk budget. A value above the profile's default disk
    /// cap leaves an unset `--max-hosting-disk` at 32 GiB, as on releases
    /// before the 5 GiB desktop default, and that 32 GiB is then saved to
    /// `config.toml` as the disk cap; to return to the default later, remove
    /// both `max-hosting-storage` and `max-hosting-disk` from the file.
    #[arg(long, env = "MAX_HOSTING_STORAGE")]
    pub max_hosting_storage: Option<u64>,

    /// Fraction (0.0 to 1.0) of the disk space available to Freenet (Freenet's
    /// own usage plus the free space on the data-dir mount) used to size the
    /// aggregate disk budget. Bounds contract state, WASM code, and the compile
    /// cache together (database overhead is extra). Default: 0.5.
    #[arg(long, env = "HOSTING_DISK_PCT")]
    pub hosting_disk_pct: Option<f64>,

    /// Upper limit in bytes on the aggregate disk budget, so a host with a very
    /// large data disk does not get an unbounded budget. Bounds contract state,
    /// WASM code, and the compile cache together (database overhead is extra).
    /// Raising this automatically raises default state storage capacity unless
    /// `--max-hosting-storage` is set lower. Default: 5 GiB on a desktop peer,
    /// 32 GiB on a gateway or hosted-mode server. Lowering it (including the
    /// 32 GiB -> 5 GiB default change for desktop peers) sheds the excess
    /// gradually, lowest-value unsubscribed contracts first.
    #[arg(long, env = "MAX_HOSTING_DISK")]
    pub max_hosting_disk: Option<u64>,

    /// Deprecated no-op retained for 2 releases while `--hosting-mem-share` is
    /// retired (#6636). Ignored when set; resident hosting memory is sized
    /// automatically at 1/8 of the host/cgroup memory limit.
    #[arg(long, env = "HOSTING_MEM_SHARE", hide = true)]
    pub hosting_mem_share: Option<f64>,

    /// Per-user secret-storage quota in bytes, for hosted mode. Limits the total
    /// on-disk size of one hosted user's secrets across all delegates, so a
    /// visitor cannot fill the node's disk. Writes past the quota are rejected;
    /// nothing is evicted, since secrets are identity and room keys rather than
    /// a cache. Default: 4 MiB. Use `0` to disable enforcement. Outside hosted
    /// mode the quota is ignored: local single-user secrets are never
    /// quota-checked.
    // Internal (#4561, P5 of #4381): charges both the secret-value blobs and the
    // `.keys` enumeration registry under `users/<user_id>/`, so many or large
    // keys count too. Per-user snapshots are disabled (hosted users are
    // transient), so there is no `.snapshots/` growth to charge. Local
    // single-user secrets keep their snapshots.
    #[arg(long = "per-user-secret-quota", env = "PER_USER_SECRET_QUOTA")]
    pub per_user_secret_quota_bytes: Option<u64>,

    /// Per-delegate secret-storage quota in bytes for this node's own (non-hosted)
    /// delegate secrets. Limits the on-disk size of one delegate's secrets,
    /// including their key index and overwrite history. Writes that would grow
    /// past the quota are rejected; nothing is evicted, and a delegate already
    /// over it keeps its data. Default: 64 MiB. Use `0` to disable.
    #[arg(
        long = "local-delegate-secret-quota",
        env = "LOCAL_DELEGATE_SECRET_QUOTA"
    )]
    pub local_delegate_secret_quota_bytes: Option<u64>,

    /// Seconds of inactivity after which a hosted user's data is reclaimed by a
    /// background sweep. This keeps a public "try Freenet" node's storage
    /// bounded: a visitor who walks away has their namespace reclaimed. The
    /// clock is real calendar time and survives restarts. Default: 2_592_000
    /// (30 days). Use `0` to disable the sweep. Ignored outside hosted mode.
    // Internal (#4561, P5 of #4381): Local single-user data lives outside the
    // `users/<id>/` tree the sweep walks, so it is never enumerated.
    #[arg(long = "per-user-inactive-ttl", env = "PER_USER_INACTIVE_TTL")]
    pub per_user_inactive_ttl_secs: Option<u64>,

    /// How often, in seconds, the inactive-user reclaim sweep runs. Only used
    /// when hosted mode is on and `--per-user-inactive-ttl` is non-zero.
    /// Default: 3_600 (hourly), which is fine-grained next to the 30-day
    /// default TTL while keeping the sweep's disk walk cheap. A value of `0` is
    /// treated as the default.
    #[arg(
        long = "inactive-user-sweep-interval",
        env = "INACTIVE_USER_SWEEP_INTERVAL"
    )]
    pub inactive_user_sweep_interval_secs: Option<u64>,

    /// Byte budget for the compiled-WASM contract module cache. The delegate
    /// cache gets a quarter of this on top, so the combined ceiling is about
    /// 1.25 times the value you set. When a cache would exceed its budget on
    /// insert, least-recently-used modules are dropped until it fits. When
    /// unset, desktop peers (when neither `--is-gateway` nor `--hosted-mode`
    /// is set) cap effective RAM scaling at 512 MiB (yielding 64 MiB), while
    /// gateways and hosted-mode nodes scale with full system/cgroup RAM: total
    /// RAM / 8, clamped to between 64 MiB and 4 GiB.
    // Internal (#4441): the delegate fraction is
    // `DELEGATE_MODULE_CACHE_BUDGET_DIVISOR`, currently 1/4. Bounding by bytes
    // rather than entry count is what stops a node hosting many contracts from
    // thrashing the cache and recompiling on every access.
    #[arg(long, env = "FREENET_MODULE_CACHE_BUDGET_BYTES")]
    pub module_cache_budget_bytes: Option<usize>,

    /// Bound the CPU time and memory of compiling contract code: `off`,
    /// `dry-run` or `enforce` (default). In `dry-run` a hard-capped helper
    /// process checks a module on a thread of its own while the normal compile
    /// proceeds without waiting for it, and the node logs what it would refuse
    /// (a module is skipped when another dry-run check is running or memory is
    /// short); no outcome changes. `enforce` refuses what the check refuses.
    /// Delegate code is covered in `enforce` only on a node run with
    /// `--hosted-mode`. `enforce` needs a service memory limit of at least about
    /// 2.35 to 2.78 GiB, depending on active compile threads (~2.49 GiB on
    /// standard 2-core service units), or none: on a smaller limit the node
    /// cannot spare a worker beside its own memory, the startup check marks
    /// isolation degraded, and compiles are not checked. Linux only; other
    /// platforms ignore it. A value
    /// set here or through the environment is written to config.toml and counts
    /// as a choice from then on: the node does not follow a later change of the
    /// default until the key is removed from the file.
    #[arg(long, env = "FREENET_COMPILE_ISOLATION", value_enum)]
    pub compile_isolation: Option<CompileIsolationMode>,

    /// Write the local append-only diagnostic event log (`_EVENT_LOG`).
    ///
    /// On by default in `local` mode, off in `network` mode. Local mode is a
    /// single-node development mode where the log is the whole point; in
    /// network mode it costs real disk for something nothing currently reads.
    ///
    /// The log stays on this machine. It is separate from the telemetry that
    /// feeds telemetry.freenet.org, which this flag does not affect, and
    /// `freenet service report` does not include it. On a live peer, writing it
    /// cost around 61 MiB per hour and accounted for 95% of the process's
    /// fsyncs, so turn it on for nodes you operate and expect to post-mortem.
    // Internal (#4968): `fdev verify-state` consumes `_EVENT_LOG_LOCAL`. The
    // telemetry sink is a separate in-memory `TelemetryReporter` fed off the
    // same event stream. The measurement above was on a live 0.2.111 peer.
    #[arg(
        long = "enable-event-log",
        env = "FREENET_ENABLE_EVENT_LOG",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub enable_event_log: Option<bool>,

    /// Seconds to wait on shutdown for in-flight client operations
    /// (PUT, GET, UPDATE, SUBSCRIBE) to finish before peer connections are torn
    /// down. Set to 0 to disable. Default: 30.
    // See `Config::shutdown_drain_secs` for the full rationale.
    #[arg(long, env = "SHUTDOWN_DRAIN_SECS")]
    pub shutdown_drain_secs: Option<u64>,

    /// Turn off the node's automatic update check. Off by default, and a normal
    /// release node must not set it: with it set, the node stops picking up the
    /// security and protocol updates Freenet ships frequently.
    ///
    /// This is for deployments built from source that deliberately run ahead of
    /// the latest release, such as web.freenet.org. Without it, such a build
    /// spots the newer published release, exits with code 42 to request an
    /// update, and is then either replaced by the stock release or left
    /// restart-looping. Builds from a dirty working tree already skip the check.
    ///
    /// It also stops the `freenet update` that a service supervisor runs after
    /// the node exits from installing anything. Running `freenet update`
    /// yourself, or `freenet update --force`, still updates the node.
    // Internal (#4690): dirty builds are exempt via `build_info::GIT_DIRTY`;
    // this flag covers the clean-but-unofficial case `GIT_DIRTY` misses.
    //
    // A running node records it in the updater state directory
    // (`auto_update::AUTO_UPDATE_OPT_OUT_FILE`, lifecycle documented there) so
    // the post-exit `freenet update` can see it (#6664). That record is not
    // the config file: this stays unpersisted.
    //
    // Deliberately a plain boolean flag with no `env` binding: a truthy env
    // value is easy to leave set by accident, and silently disabling
    // auto-update fleet-wide is the exact failure this must avoid. The one
    // bespoke deployment sets it explicitly in its service `ExecStart`.
    #[arg(long = "disable-auto-update")]
    pub disable_auto_update: bool,

    #[command(flatten)]
    pub telemetry: TelemetryArgs,

    #[command(flatten)]
    pub otel: OtelArgs,
}

impl Default for ConfigArgs {
    fn default() -> Self {
        Self {
            mode: Some(OperationMode::Network),
            network_api: NetworkArgs {
                address: Some(default_listening_address()),
                network_port: Some(default_network_api_port()),
                public_address: None,
                public_port: None,
                is_gateway: false,
                skip_load_from_network: true,
                ignore_protocol_checking: false,
                gateways: None,
                gateway: None,
                location: None,
                // Unset, as a bare CLI parse leaves it (NetworkArgs::bandwidth_limit).
                // Since #6047 the limit caps every rate update, so a library default
                // here would silently cap callers that pick a faster controller.
                bandwidth_limit: None,
                total_bandwidth_limit: None,
                min_bandwidth_per_connection: None,
                blocked_addresses: None,
                event_loop_channel_capacity: None,
                transient_budget: Some(DEFAULT_TRANSIENT_BUDGET),
                transient_ttl_secs: Some(DEFAULT_TRANSIENT_TTL_SECS),
                min_connections: None,
                max_connections: None,
                streaming_threshold: None, // Default: 64KB (set in NetworkApiConfig)
                ledbat_min_ssthresh: None, // Uses default from NetworkApiConfig
                congestion_control: None,  // Default: fixedrate (set in NetworkApiConfig)
                bbr_startup_rate: None,    // Uses default from BBR config
                transport_quic: None,      // Default: prefer on every platform
                quic_max_paths: None,      // Default: the node's connection limit
                quic_data_percent: None,   // Default: this release's share of pairs
                quic_floor_gate_percent: None, // Default: floor_gate::DEFAULT_ROLLOUT_PERCENT
                quic_ignore_crash_breaker: None,
            },
            ws_api: WebsocketApiArgs {
                // `None`, NOT an explicit address: this is the "operator said
                // nothing" state, so it must fall through to
                // `resolve_ws_api_address` and land on loopback. Pinning
                // `Some(default_listening_address())` here took the Explicit
                // branch and silently reinstated the wildcard bind for every
                // programmatic composition (GHSA-824h-7x5x-wfmf). Contrast
                // `network_api.address` above, which SHOULD stay `::`: that is
                // the overlay transport, which does have to accept peers.
                address: None,
                ws_api_port: Some(default_ws_api_port()),
                token_ttl_seconds: None,
                token_cleanup_interval_seconds: None,
                allowed_host: None,
                allowed_source_cidrs: None,
                hosted_mode: None,
                per_user_op_rate_limit: None,
                per_user_op_burst: None,
                per_user_export_min_interval_secs: None,
                hosted_max_active_users: None,
                custom_domain_targets: None,
                identity_handoff_source: None,
                identity_handoff_origins: None,
            },
            secrets: Default::default(),
            log_level: Some(tracing::log::LevelFilter::Info),
            config_paths: Default::default(),
            id: None,
            version: false,
            max_blocking_threads: None,
            max_hosting_storage: None,
            hosting_disk_pct: None,
            max_hosting_disk: None,
            hosting_mem_share: None,
            per_user_secret_quota_bytes: None,
            local_delegate_secret_quota_bytes: None,
            per_user_inactive_ttl_secs: None,
            inactive_user_sweep_interval_secs: None,
            module_cache_budget_bytes: None,
            compile_isolation: None,
            enable_event_log: None,
            shutdown_drain_secs: None,
            disable_auto_update: false,
            telemetry: Default::default(),
            otel: Default::default(),
        }
    }
}

/// Every `config.toml` key a release has emitted with an underscore, listed
/// with the kebab-case spelling(s) also accepted for it (#5124).
///
/// The FIRST entry of each group is the spelling the node writes; the rest are
/// aliases accepted on read. Declaration order is load-bearing — it is the
/// precedence order [`redundant_key_spellings`] applies, and it is what makes
/// the resolution preserve the value the previous release was using.
///
/// When #5130 flips what is emitted, the first entry must move with it, or that
/// property silently inverts and an upgrade starts changing effective configs.
///
/// Kept beside [`ConfigArgs::read_config`], which needs it, and re-used by the
/// tests so the `#[serde(alias = ...)]` attributes and this list cannot drift
/// apart. `config::tests::key_spelling_groups_match_the_serde_aliases` pins
/// that.
const CONFIG_KEY_SPELLINGS: &[&[&str]] = &[
    &["public_network_address", "public-network-address"],
    &["public_port", "public-network-port", "public-port"],
    &["bandwidth_limit", "bandwidth-limit"],
    &["total_bandwidth_limit", "total-bandwidth-limit"],
    &[
        "min_bandwidth_per_connection",
        "min-bandwidth-per-connection",
    ],
    &["blocked_addresses", "blocked-addresses"],
    &["event_loop_channel_capacity", "event-loop-channel-capacity"],
    &["skip_load_from_network", "skip-load-from-network"],
    &["transport_keypair", "transport-keypair"],
    &["log_level", "log-level"],
    &["contracts_dir", "contracts-dir"],
    &["delegates_dir", "delegates-dir"],
    &["secrets_dir", "secrets-dir"],
    &["db_dir", "db-dir"],
    &["event_log", "event-log"],
    &["data_dir", "data-dir"],
    &["config_dir", "config-dir"],
    &["log_dir", "log-dir"],
    &["wasmtime_cache_dir", "wasmtime-cache-dir"],
    &["is_gateway", "is-gateway"],
    &["max_blocking_threads", "max-blocking-threads"],
];

/// The same, for the `[[gateways]]` entries of `gateways.toml`.
///
/// Separate from [`CONFIG_KEY_SPELLINGS`] because these keys are NESTED — they
/// live inside an array of tables, not at the document root — so the two are
/// applied by different walkers and must not be mixed.
const GATEWAY_KEY_SPELLINGS: &[&[&str]] = &[&["public_key", "public-key"]];

/// The same again, for the nested `[gateways.address]` table.
///
/// `host_address` is the legacy single-string form, and it is what the node
/// EMITS for `Address::HostAddress` — so an operator hyphenating the key their
/// own `gateways.toml` contains hits the identical hard failure `public_key`
/// did. Separate table because it is one level deeper still.
const GATEWAY_ADDRESS_KEY_SPELLINGS: &[&[&str]] = &[&["host_address", "host-address"]];

/// The redundant spellings to drop when a config file gives one setting under
/// more than one of its accepted names. Empty for the overwhelmingly common
/// case of a file that spells each key once.
///
/// Accepting two spellings for a key (#5124) makes a file carrying BOTH
/// ambiguous, and serde resolves that by refusing the file outright with
/// `duplicate field ...`. A config parse failure is fatal, so without this the
/// node would not start — on a file that worked on every earlier release, where
/// the not-yet-recognized spelling was simply ignored as an unknown key.
///
/// That is not a hypothetical file. The operator most likely to have one is
/// precisely the one who hit #5124: tried the hyphenated key, saw nothing
/// happen, added the underscored key, and left the dead line behind. It is
/// easier still to produce after the fix — add the hyphenated key next to the
/// underscored one the node itself wrote.
///
/// The winner is the FIRST spelling present in [`CONFIG_KEY_SPELLINGS`] order,
/// i.e. the one the node emits when it is there. So an upgrade never silently
/// changes a node's effective configuration: the value that wins is the value
/// the previous release was already using. The loser is dropped with a warning
/// naming both, and the next write-back removes it from the file for good.
fn redundant_key_spellings(
    groups: &[&[&'static str]],
    source: &str,
    contains: impl Fn(&str) -> bool,
    // Separate from `contains` so it runs only on the rare ambiguous path.
    // Rendering a value goes through `toml::Value`'s `Display`, which carries
    // an internal `unwrap`, and there is no reason to put that on every boot
    // over operator-controlled data to build a message almost never shown.
    value_of: impl Fn(&str) -> String,
) -> Vec<(&'static str, String)> {
    let mut redundant = Vec::new();
    for group in groups {
        let mut present = group.iter().copied().filter(|key| contains(key));
        let Some(keep) = present.next() else {
            continue;
        };
        for ignored in present {
            // Escaped and capped. A value reaches this message from the
            // REMOTE gateway index too, where it is not operator-controlled:
            // `toml::Value`'s Display renders an embedded newline as a raw
            // newline, so an unescaped value lets a compromised or MITM'd index
            // write attacker-chosen lines — including a forged `warning:`
            // prefix — into the node's stderr and journal.
            let render = |key| {
                let value = value_of(key);
                // `value_of` already yields the TOML rendering — a string comes
                // back quoted, a number bare. Escaping unconditionally would
                // double-quote every path and turn every integer into a quoted
                // string, making the message harder to read than before. Only a
                // value that could forge a log line needs it.
                // `\u{2028}`/`\u{2029}` are belt-and-braces: journald and stderr
                // split on `\n` only, so they cannot forge a line there, but a
                // downstream consumer that treats them as breaks is cheap to
                // rule out. TOML's own Display escapes every other control
                // character already, and renders only `\n` raw.
                let value = if value.contains(['\n', '\r', '\u{2028}', '\u{2029}']) {
                    format!("{value:?}")
                } else {
                    value
                };
                match value.char_indices().nth(200) {
                    Some((cut, _)) => format!("{}… (truncated)", &value[..cut]),
                    None => value,
                }
            };
            let (kept_value, ignored_value) = (render(keep), render(ignored));
            // Name both VALUES, not just both keys. The precedence rule spends
            // the operator's newly-typed setting to buy upgrade safety, and
            // this message is the whole of what they get back for it: without
            // the values it does not say which line to delete to get the
            // outcome they were reaching for. Deliberately does NOT promise the
            // ignored key is removed automatically — that only happens for
            // `config.toml`, and telling an operator it is handled reads as
            // "nothing to do here", which is the confusion this all started as.
            let message = format!(
                "`{ignored} = {ignored_value}` in {source} is ignored: \
                 `{keep} = {kept_value}` is also set and wins. They are two \
                 spellings of one setting (#5124), and the node is using \
                 {kept_value}. To use {ignored_value} instead, delete the \
                 `{keep}` line."
            );
            // Both, deliberately. `read_config` runs inside `ConfigArgs::build`,
            // which the node calls one line BEFORE `set_logger`
            // (`bin/freenet.rs`), so no subscriber is installed yet and the
            // tracing event alone would be swallowed — leaving the operator with
            // a silently-ignored setting, which is the failure this whole change
            // is about. The tracing event is kept for library consumers that do
            // have a subscriber by then. Same reasoning as the `eprintln!`s in
            // `node/p2p_impl.rs`.
            tracing::warn!("{message}");
            eprintln!("warning: {message}");
            // Returned as well as emitted, so a test can pin the wording — the
            // message is the whole compensation for the precedence rule
            // ignoring the operator's newer line.
            redundant.push((ignored, message));
        }
    }
    redundant
}

/// Parse `gateways.toml`, resolving duplicate key spellings the same way
/// [`ConfigArgs::read_config`] does for `config.toml`.
///
/// `public_key` accepts `public-key` (#5124), which makes a file carrying both
/// ambiguous — and `gateways.toml` is hand-edited (pinned peers, isolated
/// networks, test harnesses pre-populating a `--config-dir`), so such a file is
/// exactly as reachable as the `config.toml` case.
///
/// Getting this wrong here is worse than in `config.toml`, because the failure
/// is INTERMITTENT: the local-cache read on the remote-index-success path
/// swallows parse errors, while the fallback path propagates them. A node would
/// run happily for months and then refuse to start the first time freenet.org
/// was unreachable — the exact outage in which the cache is supposed to save
/// it, and long after the edit that caused it.
fn parse_gateways_toml(content: &str, source: &str) -> Result<Gateways, toml::de::Error> {
    let mut table = toml::from_str::<toml::Table>(content)?;
    let mut normalized = false;
    if let Some(toml::Value::Array(entries)) = table.get_mut("gateways") {
        for entry in entries {
            let Some(map) = entry.as_table_mut() else {
                continue;
            };
            let redundant = redundant_key_spellings(
                GATEWAY_KEY_SPELLINGS,
                source,
                |key| map.contains_key(key),
                |key| map.get(key).map(|v| v.to_string()).unwrap_or_default(),
            );
            for (key, _) in redundant {
                map.remove(key);
                normalized = true;
            }
            // And one level deeper: `[gateways.address]` has its own key with
            // the same history.
            if let Some(address) = map.get_mut("address").and_then(|a| a.as_table_mut()) {
                let redundant = redundant_key_spellings(
                    GATEWAY_ADDRESS_KEY_SPELLINGS,
                    source,
                    |key| address.contains_key(key),
                    |key| address.get(key).map(|v| v.to_string()).unwrap_or_default(),
                );
                for (key, _) in redundant {
                    address.remove(key);
                    normalized = true;
                }
            }
        }
    }
    if normalized {
        toml::Value::Table(table).try_into::<Gateways>()
    } else {
        // Unambiguous file: keep the parse whose errors carry line/column.
        toml::from_str::<Gateways>(content)
    }
}

impl ConfigArgs {
    pub fn current_version(&self) -> &str {
        PCK_VERSION
    }

    #[cfg(test)]
    fn read_config(dir: &Path) -> std::io::Result<Option<Config>> {
        Self::read_config_with_meta(dir, CliRoles::default()).map(|opt| opt.map(|(cfg, _)| cfg))
    }

    /// Locate the configuration file in `dir`, preferring exact `config.toml`,
    /// then exact `config.json`, then a fallback `config*.toml`/`config*.json`
    /// entry. Exact matches never call `read_dir` (#5038).
    fn locate_config_file(
        dir: &Path,
        emit_warnings: bool,
    ) -> std::io::Result<Option<(PathBuf, &'static str)>> {
        if !dir.exists() {
            return Ok(None);
        }

        // Prefer an exact `config.toml` / `config.json` match over any other
        // `config*` name (e.g. `config.bak.toml`). `read_dir`'s iteration order
        // is not guaranteed, so the fuzzy fallback below could otherwise
        // silently pick up a backup file instead of the real config. This pass
        // deliberately does not touch `read_dir` at all, so it is immune to
        // iteration-order nondeterminism by construction rather than by luck
        // — which is what `read_config_finds_exact_config_without_listing_the_directory`
        // pins. (#5038)
        const EXACT_NAMES: &[(&str, &str)] = &[("config.toml", "toml"), ("config.json", "json")];
        let mut located: Option<(PathBuf, &'static str)> = None;
        for &(filename, ext) in EXACT_NAMES {
            let candidate = dir.join(filename);
            if candidate.is_file() {
                if emit_warnings {
                    tracing::debug!(filename = %filename, "Found exact configuration file");
                }
                located = Some((candidate, ext));
                break;
            }
        }

        // toml now wins over json deterministically, where the old fuzzy scan
        // took whichever `read_dir` yielded first. That is the point of the
        // fix, but it has a sharp edge worth saying out loud: `build()` writes
        // `config.toml` unconditionally, so a `config.json` operator gets one
        // created beside theirs on first boot and from then on their json is
        // never read again. Silently preferring one of two present configs is
        // the same invisible-config failure this fix exists to remove, so say
        // which one won.
        if emit_warnings
            && matches!(located.as_ref(), Some((p, _)) if p.file_name().is_some_and(|n| n == "config.toml"))
            && dir.join("config.json").is_file()
        {
            tracing::warn!(
                "both config.toml and config.json are present in {}; loading config.toml \
                 and IGNORING config.json. Remove whichever is not the one you edit.",
                dir.display()
            );
        }

        if located.is_none() {
            let mut read_dir = std::fs::read_dir(dir)?;
            located = read_dir.find_map(|e| {
                let e = e.ok()?;
                let path = e.path();
                if path.is_dir() {
                    return None;
                }
                let filename = e.file_name().to_string_lossy().into_owned();
                if !filename.starts_with("config") {
                    return None;
                }
                let ext = filename.rsplit('.').next()?;
                match ext {
                    "toml" => {
                        if emit_warnings {
                            // `warn`, not `debug`: #5038 is about a
                            // config that is invisibly not the one you
                            // edited. Loading `config.bak.toml` because
                            // no `config.toml` exists is exactly that,
                            // and at debug level nobody sees it.
                            tracing::warn!(
                                filename = %filename,
                                "no exact config.toml/config.json found; falling back to this \
                                 config* file. Rename it to config.toml if it is the one you edit."
                            );
                        }
                        Some((path, "toml"))
                    }
                    "json" => {
                        if emit_warnings {
                            // Same reasoning as the `toml` arm above.
                            // A fuzzy-matched `config*.json` is just as
                            // invisibly-not-the-file-you-edited.
                            tracing::warn!(
                                filename = %filename,
                                "no exact config.toml/config.json found; falling back to this \
                                 config* file. Rename it to config.json if it is the one you edit."
                            );
                        }
                        Some((path, "json"))
                    }
                    _ => None,
                }
            });
        }

        Ok(located)
    }

    /// Read the configuration a node in `mode` starts from (#6779).
    ///
    /// `freenet local` keeps its own `config.toml` under
    /// [`LOCAL_CONFIG_SUBDIR`], because `build()` persists the effective
    /// config and the installed service (`freenet network`, no flags) reads
    /// the shared file, so a local run's flags (`--ws-api-port 7510`, say)
    /// must not land there and move the service. Until the local file exists,
    /// a local node reads the shared file so choices made there still apply;
    /// it then writes only its own file. Seeding happens once: a later change
    /// to the shared file does not reach a local node that already has its
    /// own file, except `telemetry-enabled = false`, which `build()` applies
    /// on every local boot.
    ///
    /// With no mode on the command line (bare `freenet`), the mode is the
    /// shared file's, or local when there is no shared file but a local one
    /// that does not name network mode, so a node that resolves to local mode
    /// reads the same file it writes.
    fn read_mode_config(
        dir: &Path,
        mode: Option<OperationMode>,
        cli: CliRoles,
    ) -> std::io::Result<Option<(Config, ConfigFileMeta)>> {
        if let Some(local_dir) = local_config_dir_with_file(dir, mode) {
            if let Some(found) = Self::read_config_with_meta(&local_dir, cli)? {
                return Ok(Some(found));
            }
        }
        Self::read_config_with_meta(dir, cli)
    }

    /// Reads the configuration file from `dir`, also reporting whether
    /// `max-number-of-connections` was explicitly present in the file (as
    /// opposed to populated by serde's field default).
    fn read_config_with_meta(
        dir: &Path,
        cli: CliRoles,
    ) -> std::io::Result<Option<(Config, ConfigFileMeta)>> {
        match Self::locate_config_file(dir, true)? {
            Some((path, ext)) => {
                tracing::debug!(path = ?path, "Reading configuration file");
                match ext {
                    "toml" => {
                        let mut file = File::open(&path)?;
                        let mut content = String::new();
                        file.read_to_string(&mut content)?;
                        let invalid_data = |e: toml::de::Error| {
                            std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
                        };
                        // Only take the value-level path when the file actually
                        // carries a key twice; the plain string parse is kept
                        // for every other file because its errors carry
                        // line/column spans that a Value-level parse loses.
                        let mut table =
                            toml::from_str::<toml::Table>(&content).map_err(invalid_data)?;
                        let redundant = redundant_key_spellings(
                            CONFIG_KEY_SPELLINGS,
                            &path.display().to_string(),
                            |key| table.contains_key(key),
                            |key| table.get(key).map(|v| v.to_string()).unwrap_or_default(),
                        );
                        for (key, _) in &redundant {
                            table.remove(*key);
                        }
                        // #6675: drop the settings that read as unset, so the
                        // merge in `build` treats them as absent.
                        let ctx = cli.context_for(&table);
                        let legacy = ctx.format < PRESENCE_CONFIG_FORMAT;
                        let unset = config_file_unset_keys(&table, &ctx);
                        let without = |keys: &[String]| {
                            let mut stripped = table.clone();
                            for key in keys {
                                stripped.remove(key);
                            }
                            stripped
                        };
                        let parse_whole = redundant.is_empty() && unset.keys.is_empty();
                        let mut read_fallback = None;
                        let (mut config, table, unset) = if parse_whole {
                            (
                                toml::from_str::<Config>(&content).map_err(invalid_data)?,
                                table,
                                unset,
                            )
                        } else {
                            let stripped = without(&unset.keys);
                            match toml::Value::Table(stripped.clone()).try_into::<Config>() {
                                Ok(config) => (config, stripped, unset),
                                // Each key was checked to be optional on its
                                // own, so this is not expected. If it happens,
                                // unset only the stale defaults, which a
                                // released node must not keep, and read every
                                // other setting as set. `build` runs before the
                                // logger exists, so the reason is recorded for
                                // `Config::log_config_file_notes`.
                                Err(error) => {
                                    read_fallback = Some(error.to_string());
                                    let stale_only = UnsetKeys {
                                        keys: unset
                                            .keys
                                            .iter()
                                            .filter(|k| {
                                                unset
                                                    .stale
                                                    .iter()
                                                    .any(|s| s == canonical_config_key(k))
                                            })
                                            .cloned()
                                            .collect(),
                                        stale: unset.stale.clone(),
                                    };
                                    let stripped = without(&stale_only.keys);
                                    match toml::Value::Table(stripped.clone()).try_into::<Config>()
                                    {
                                        Ok(config) => (config, stripped, stale_only),
                                        Err(_) => match toml::Value::Table(table.clone())
                                            .try_into::<Config>()
                                        {
                                            Ok(config) => (config, table, UnsetKeys::none()),
                                            // The file does not parse at all.
                                            // Report the error from the text,
                                            // which carries its line and
                                            // column; the table-level parse
                                            // loses them. Not when the text
                                            // spells a key twice: parsing it
                                            // would report that duplicate,
                                            // which the table already
                                            // resolved, instead of the error.
                                            Err(error) => {
                                                let error = if redundant.is_empty() {
                                                    toml::from_str::<Config>(&content)
                                                        .err()
                                                        .unwrap_or(error)
                                                } else {
                                                    error
                                                };
                                                return Err(invalid_data(error));
                                            }
                                        },
                                    }
                                }
                            }
                        };
                        let mut meta = ConfigFileMeta::from_table(&table, legacy, unset);
                        meta.read_fallback = read_fallback;
                        let secrets = Self::read_secrets(
                            config.secrets.transport_keypair_path.clone(),
                            config.secrets.nonce_path.clone(),
                            config.secrets.cipher_path.clone(),
                        )?;
                        config.secrets = secrets;
                        Ok(Some((config, meta)))
                    }
                    "json" => {
                        let mut file = File::open(&path)?;
                        let mut content = String::new();
                        file.read_to_string(&mut content)?;
                        // Same two-path shape as the TOML branch above, and for
                        // the same reason: the direct parse reports line/column,
                        // the value-level one does not.
                        let mut object = serde_json::from_str::<serde_json::Value>(&content)?;
                        let mut rewritten = false;
                        if let Some(map) = object.as_object_mut() {
                            // A JSON `null` beside another spelling of the same
                            // key has to be REMOVED, not merely ignored: it is
                            // still the field appearing twice as far as serde is
                            // concerned, so leaving it in place fails the parse
                            // even after the other spelling wins. (TOML has no
                            // null, so only this path needs any of it.)
                            //
                            // Scoped to groups that are ACTUALLY ambiguous. A
                            // lone null keeps exactly the meaning it always had
                            // — including staying an error on a key whose type
                            // rejects it — and a document with no duplicate
                            // spelling keeps the direct parse, so it keeps its
                            // line/column spans.
                            let nulls: Vec<&str> = CONFIG_KEY_SPELLINGS
                                .iter()
                                .filter(|group| {
                                    group.iter().filter(|key| map.contains_key(**key)).count() > 1
                                })
                                .flat_map(|group| group.iter().copied())
                                .filter(|key| map.get(*key).is_some_and(|value| value.is_null()))
                                .collect();
                            for key in nulls {
                                map.remove(key);
                                rewritten = true;
                            }
                            let redundant = redundant_key_spellings(
                                CONFIG_KEY_SPELLINGS,
                                &path.display().to_string(),
                                |key| map.contains_key(key),
                                |key| map.get(key).map(|v| v.to_string()).unwrap_or_default(),
                            );
                            for (key, _) in redundant {
                                map.remove(key);
                                rewritten = true;
                            }
                        }
                        // The node never writes config.json, so every key in
                        // it is the operator's.
                        let meta = ConfigFileMeta {
                            values: object
                                .as_object()
                                .map(|map| {
                                    map.iter()
                                        .filter_map(|(k, v)| {
                                            let v = toml::Value::try_from(v).ok()?;
                                            Some((canonical_config_key(k).to_string(), v))
                                        })
                                        .collect()
                                })
                                .unwrap_or_default(),
                            ..ConfigFileMeta::default()
                        };
                        let mut config = if rewritten {
                            serde_json::from_value::<Config>(object)?
                        } else {
                            serde_json::from_str::<Config>(&content)?
                        };
                        let secrets = Self::read_secrets(
                            config.secrets.transport_keypair_path.clone(),
                            config.secrets.nonce_path.clone(),
                            config.secrets.cipher_path.clone(),
                        )?;
                        config.secrets = secrets;
                        Ok(Some((config, meta)))
                    }
                    ext => Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("Invalid configuration file extension: {ext}"),
                    )),
                }
            }
            None => Ok(None),
        }
    }

    /// Parse the command line arguments and return the configuration.
    pub async fn build(self) -> anyhow::Result<Config> {
        self.build_with_gateway_sources(FREENET_GATEWAYS_INDEX, FALLBACK_GATEWAYS)
            .await
    }

    /// Build the configuration, fetching the remote gateway index from
    /// `gateways_index` when `--skip-load-from-network` is not set.
    ///
    /// The public [`build`](Self::build) wrapper passes the production
    /// [`FREENET_GATEWAYS_INDEX`] constant. Tests inject a local mock-server
    /// URL so the remote-fetch path is exercised deterministically without
    /// reaching out to `freenet.org` (which would be slow and flaky in CI).
    ///
    /// Uses NO compiled-in fallback gateways, so a test that drives the fetch
    /// into failure never ends up dialing the production gateways.
    #[cfg(test)]
    async fn build_with_gateways_index(self, gateways_index: &str) -> anyhow::Result<Config> {
        self.build_with_gateway_sources(gateways_index, &[]).await
    }

    /// Build the configuration from the remote index at `gateways_index`,
    /// with `fallback_gateways` (see [`FALLBACK_GATEWAYS`]) merged in after
    /// the on-disk cache when that fetch returns nothing.
    async fn build_with_gateway_sources(
        mut self,
        gateways_index: &str,
        fallback_gateways: &[(&str, &str)],
    ) -> anyhow::Result<Config> {
        let cli_roles = CliRoles {
            is_gateway: self.network_api.is_gateway,
            hosted_mode: self.ws_api.hosted_mode,
        };
        let cfg = if let Some(path) = self.config_paths.config_dir.as_ref() {
            if !path.exists() {
                return Err(anyhow::Error::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "Configuration directory not found",
                )));
            }

            Self::read_mode_config(path, self.mode, cli_roles)?
        } else {
            // find default application dir to see if there is a config file
            let (config, data, is_temp_dir) = {
                match ConfigPathsArgs::default_dirs(self.id.as_deref())? {
                    Either::Left(defaults) => (
                        defaults.config_local_dir().to_path_buf(),
                        defaults.data_local_dir().to_path_buf(),
                        false,
                    ),
                    Either::Right(dir) => (dir.clone(), dir, true),
                }
            };
            self.config_paths.config_dir = Some(config.clone());
            if self.config_paths.data_dir.is_none() {
                self.config_paths.data_dir = Some(data);
            }
            // Skip reading config from temp directories (test scenarios) - they won't have config files
            // and may have permission issues from previous runs
            if is_temp_dir {
                None
            } else {
                Self::read_mode_config(&config, self.mode, cli_roles)?.inspect(|_| {
                    tracing::debug!("Found configuration file in default directory");
                })
            }
        };

        // Set when the config.toml merge below discards an auto-derivable
        // `ws-api-address`; reported after resolution, and only if the bind
        // actually narrowed. Also carries the address FAMILY forward, which the
        // re-derivation must not change. See the merge site.
        let mut dropped_persisted_wildcard: Option<IpAddr> = None;
        // Set when the merge below discards a loopback `network-address` that
        // Local mode may have written (#5798). Carries the address family
        // forward.
        let mut dropped_persisted_network_loopback: Option<IpAddr> = None;
        // Set when the merge below reads a format-1 `compile-isolation = "off"`
        // as the old default; reported by `Config::log_config_file_notes`.
        let mut compile_isolation_legacy_off = false;
        let mut hosting_disk_legacy_default = false;

        // Captured BEFORE the merge below, because the merge folds a PERSISTED
        // `allowed-source-cidrs` back into `self` and `build()` then persists
        // whatever it resolves. Reading the merged value would make the
        // auto-widen sticky: one boot with the flag would pin the node to the
        // wildcard bind forever, and REMOVING the flag would never narrow it
        // again — the hardening would permanently miss every node that ever set
        // an allow-list. The address itself already gets exactly this
        // treatment; the grant that widens it has to match.
        let cidrs_granted_this_boot = self.ws_api.allowed_source_cidrs.clone();

        // The settings config.toml set, so the rewrite below keeps the ones
        // the node still runs with as choices (#6675).
        let mut file_values = toml::Table::new();
        let mut config_read_fallback = None;
        // Whether this boot started from a config file. If it did, failing to
        // write this node's file is a failed rewrite, not a failed first
        // write: a local node that seeded from the shared file (#6779) starts
        // from that file again next time.
        let read_a_config_file = cfg.is_some();
        // The command line's or environment's `telemetry-enabled`, `None` when
        // neither chose one (#6785).
        let cli_telemetry_enabled = self.telemetry.enabled;
        let mut file_telemetry_prompted = false;

        // merge the configuration from the file with the command line arguments
        if let Some((cfg, file_meta)) = cfg {
            let max_connections_explicit =
                file_meta.values.contains_key("max-number-of-connections");
            // The sentinels below re-read a value released nodes wrote as their
            // default. In a file of `PRESENCE_CONFIG_FORMAT` or later the node
            // writes no defaults, so the same value there is a choice (#6675).
            let file_legacy = file_meta.legacy;
            self.secrets.merge(cfg.secrets);
            self.mode.get_or_insert(cfg.mode);
            // GHSA-824h-7x5x-wfmf upgrade migration. `build()` persists the
            // RESOLVED config, so every node that has ever booted in network
            // mode already has the old auto-default written into its
            // config.toml as a literal `ws-api-address`. A plain get_or_insert
            // would merge that back and pin the whole existing fleet to the
            // wildcard bind forever — the hardening would reach fresh installs
            // only, which is no hardening at all.
            //
            // The sentinel is "a value this code could have written itself"
            // (`is_auto_derivable_ws_api_address`), which is why it includes
            // the loopback default and not just the wildcards: persisting the
            // post-migration `::1` and then reading it back as an operator
            // choice would permanently disable the auto-widen remedy the
            // release note points people at. Any OTHER persisted value
            // (`127.0.0.1`, a specific interface IP) this code never writes on
            // its own, so it is an explicit choice and is preserved unchanged.
            //
            // CLI/env values are parsed into `self` BEFORE this merge, so
            // `--ws-api-address ::` still wins on every boot. Accepted,
            // release-note-worthy edge: an operator who hand-edited a wildcard
            // into config.toml with no CLI flag and no allow-list is
            // indistinguishable from the old auto-default and gets re-derived
            // to loopback. The remedy is one flag.
            if !is_auto_derivable_ws_api_address(cfg.ws_api.address) {
                self.ws_api.address.get_or_insert(cfg.ws_api.address);
            } else if self.ws_api.address.is_none() {
                // Only note it if the re-derivation actually CHANGES the bind.
                // A node with an overlay/proxy grant drops the persisted
                // wildcard here and auto-widens straight back to it, and
                // announcing "ignoring your address" on every boot of a node
                // whose bind never moved is how a log line gets tuned out.
                dropped_persisted_wildcard = Some(cfg.ws_api.address);
            }
            self.ws_api.ws_api_port.get_or_insert(cfg.ws_api.port);
            self.ws_api
                .token_ttl_seconds
                .get_or_insert(cfg.ws_api.token_ttl_seconds);
            self.ws_api
                .token_cleanup_interval_seconds
                .get_or_insert(cfg.ws_api.token_cleanup_interval_seconds);
            if !cfg.ws_api.allowed_hosts.is_empty() {
                self.ws_api
                    .allowed_host
                    .get_or_insert(cfg.ws_api.allowed_hosts);
            }
            if !cfg.ws_api.allowed_source_cidrs.is_empty() {
                self.ws_api.allowed_source_cidrs.get_or_insert(
                    cfg.ws_api
                        .allowed_source_cidrs
                        .iter()
                        .map(|net| net.to_string())
                        .collect(),
                );
            }
            self.ws_api
                .hosted_mode
                .get_or_insert(cfg.ws_api.hosted_mode);
            self.ws_api
                .per_user_op_rate_limit
                .get_or_insert(cfg.ws_api.per_user_op_rate_limit);
            self.ws_api
                .per_user_op_burst
                .get_or_insert(cfg.ws_api.per_user_op_burst);
            self.ws_api
                .per_user_export_min_interval_secs
                .get_or_insert(cfg.ws_api.per_user_export_min_interval_secs);
            self.ws_api
                .hosted_max_active_users
                .get_or_insert(cfg.ws_api.hosted_max_active_users);
            if !cfg.ws_api.custom_domain_targets.is_empty() {
                self.ws_api
                    .custom_domain_targets
                    .get_or_insert(cfg.ws_api.custom_domain_targets);
            }
            if let Some(source) = cfg.ws_api.identity_handoff_source {
                self.ws_api.identity_handoff_source.get_or_insert(source);
            }
            if !cfg.ws_api.identity_handoff_origins.is_empty() {
                self.ws_api
                    .identity_handoff_origins
                    .get_or_insert(cfg.ws_api.identity_handoff_origins);
            }
            // #5798: `freenet local` used to persist its loopback default as
            // `network-address`, and local and network mode share this file, so
            // every later `freenet network` boot inherited it and bound the P2P
            // socket where no peer can reach it. Each network boot then
            // rewrote the file with `mode = "network"`, so by now the file's
            // mode cannot say who wrote the address; only the value can. The
            // two loopbacks Local mode has ever written are therefore treated
            // as re-derivable for a non-gateway network node, like
            // `is_auto_derivable_ws_api_address` above. A flag or env value
            // still wins. Gateways keep theirs, and so do nodes on a local or
            // test network (`skip_load_from_network`, which persists once set):
            // loopback may be deliberate there, and `NodeConfig::new` still
            // warns if one of their gateways is remote. Every other non-gateway
            // loads the public gateways, so a loopback bind cannot reach them.
            // Accepted edge: a non-gateway whose config.toml holds exactly `::1`
            // or `127.0.0.1` because an operator wrote it by hand, or passed it
            // as a flag on an earlier boot (flags persist), is re-derived too.
            // The remedy is to pass the flag on every boot, and
            // `Config::log_network_address_migration` names the value ignored.
            let persisted_network_address = cfg.network_api.address;
            let rederive = self.network_api.address.is_none()
                && self.mode.unwrap_or(OperationMode::Network) == OperationMode::Network
                && !(self.network_api.is_gateway || cfg.is_gateway)
                && !(self.network_api.skip_load_from_network
                    || cfg.network_api.skip_load_from_network)
                && is_local_mode_default_network_address(persisted_network_address);
            if rederive {
                dropped_persisted_network_loopback = Some(persisted_network_address);
            } else {
                self.network_api
                    .address
                    .get_or_insert(persisted_network_address);
            }
            self.network_api
                .network_port
                .get_or_insert(cfg.network_api.port);
            if let Some(addr) = cfg.network_api.public_address {
                self.network_api.public_address.get_or_insert(addr);
            }
            if let Some(port) = cfg.network_api.public_port {
                self.network_api.public_port.get_or_insert(port);
            }
            if let Some(limit) = cfg.network_api.bandwidth_limit {
                self.network_api.bandwidth_limit.get_or_insert(limit);
            }
            if let Some(addrs) = cfg.network_api.blocked_addresses {
                self.network_api
                    .blocked_addresses
                    .get_or_insert_with(|| addrs.into_iter().collect());
            }
            self.network_api
                .transient_budget
                .get_or_insert(cfg.network_api.transient_budget);
            self.network_api
                .transient_ttl_secs
                .get_or_insert(cfg.network_api.transient_ttl_secs);
            self.network_api
                .min_connections
                .get_or_insert(cfg.network_api.min_connections);
            // Migrate persisted `max-number-of-connections = 200` (the pre-0.2.169
            // default) down to `DEFAULT_MAX_CONNECTIONS` (64) on non-gateway peers
            // unless overridden by CLI/env or incompatible with `min_connections`
            // (so we never invert `min_connections > max_connections`).
            // For gateways, preserve any explicitly written `max-number-of-connections`
            // (including an explicit `64`) and only fall through to
            // `DEFAULT_GATEWAY_MAX_CONNECTIONS` (200) when the key was omitted from
            // the file or when promoting a peer that held the peer default (`64`).
            let effective_min_connections = self
                .network_api
                .min_connections
                .unwrap_or(DEFAULT_MIN_CONNECTIONS);
            let effective_is_gateway = self.network_api.is_gateway || cfg.is_gateway;
            let skip_persisted_max_connections = if !max_connections_explicit {
                true
            } else if effective_is_gateway {
                file_legacy
                    && !cfg.is_gateway
                    && cfg.network_api.max_connections == DEFAULT_MAX_CONNECTIONS
            } else {
                let migrating_legacy = file_legacy
                    && cfg.network_api.max_connections == LEGACY_DEFAULT_MAX_CONNECTIONS
                    && effective_min_connections <= DEFAULT_MAX_CONNECTIONS;
                if migrating_legacy && self.network_api.max_connections.is_none() {
                    tracing::info!(
                        previous_max_connections = LEGACY_DEFAULT_MAX_CONNECTIONS,
                        new_max_connections = DEFAULT_MAX_CONNECTIONS,
                        "Migrating persisted legacy max-number-of-connections default to small-world cap"
                    );
                }
                migrating_legacy
            };
            if !skip_persisted_max_connections {
                self.network_api
                    .max_connections
                    .get_or_insert(cfg.network_api.max_connections);
            }
            if cfg.network_api.streaming_threshold != default_streaming_threshold() {
                self.network_api
                    .streaming_threshold
                    .get_or_insert(cfg.network_api.streaming_threshold);
            }
            // Merge LEDBAT min_ssthresh: CLI args override config file, config file overrides default
            if self.network_api.ledbat_min_ssthresh.is_none() {
                self.network_api.ledbat_min_ssthresh = cfg.network_api.ledbat_min_ssthresh;
            }
            // Merge congestion control: CLI args override config file
            if self.network_api.congestion_control.is_none()
                && cfg.network_api.congestion_control != default_congestion_control()
            {
                self.network_api
                    .congestion_control
                    .get_or_insert(cfg.network_api.congestion_control);
            }
            if self.network_api.bbr_startup_rate.is_none() {
                self.network_api.bbr_startup_rate = cfg.network_api.bbr_startup_rate;
            }
            // Any value in the file is merged, "off" included: an operator
            // who wrote "off" must keep it even if a later release changes
            // the default. A value this binary does not know is kept as well
            // (and treated as off when used), so a later release's setting
            // survives a rollback's rewrite of the file.
            if self.network_api.transport_quic.is_none() {
                self.network_api.transport_quic = cfg.network_api.transport_quic.clone();
            }
            // Merged whatever it holds, an unparsable value included, like
            // `transport-quic` above.
            if let Some(limit) = cfg.network_api.quic_max_paths.clone() {
                self.network_api.quic_max_paths.get_or_insert(limit);
            }
            if let Some(percent) = cfg.network_api.quic_data_percent.clone() {
                self.network_api.quic_data_percent.get_or_insert(percent);
            }
            if let Some(percent) = cfg.network_api.quic_floor_gate_percent.clone() {
                self.network_api
                    .quic_floor_gate_percent
                    .get_or_insert(percent);
            }
            if cfg.network_api.quic_ignore_crash_breaker {
                self.network_api
                    .quic_ignore_crash_breaker
                    .get_or_insert(true);
            }
            if let Some(limit) = cfg.network_api.total_bandwidth_limit {
                self.network_api.total_bandwidth_limit.get_or_insert(limit);
            }
            if let Some(min_bw) = cfg.network_api.min_bandwidth_per_connection {
                self.network_api
                    .min_bandwidth_per_connection
                    .get_or_insert(min_bw);
            }
            self.network_api
                .event_loop_channel_capacity
                .get_or_insert(cfg.network_api.event_loop_channel_capacity);
            // `--is-gateway` is a plain on/off flag: when absent we can't tell
            // "not a gateway" from "flag not passed", so only let the file turn
            // it ON. A saved gateway then stays a gateway on a bare restart (the
            // reference-ping and iface-tx flags below have the same limitation).
            if cfg.is_gateway {
                self.network_api.is_gateway = true;
            }
            // Same on/off-flag limitation: only let the file turn this ON, so a
            // node set up to run isolated stays isolated on a bare restart
            // instead of going back to fetching the public gateway list.
            if cfg.network_api.skip_load_from_network {
                self.network_api.skip_load_from_network = true;
            }
            if let Some(loc) = cfg.location {
                self.network_api.location.get_or_insert(loc);
            }
            self.log_level.get_or_insert(cfg.log_level);
            // #4565 / #6636 upgrade migration: skip merging `cfg.max_hosting_storage`
            // when it matches the legacy 1 GiB flat sentinel or the node's disk
            // cap, so upgrading or raising `--max-hosting-disk` on an existing node
            // is never silently pinned to the previous cap. Explicit operator
            // overrides still persist across flagless restarts.
            //
            // An ABSENT key deserializes to 32 GiB, so only a key the file sets
            // is merged. Releases 0.2.173 and 0.2.174 skipped the key at exactly
            // 32 GiB, and earlier ones wrote a RAM-scaled value of at most 1 GiB,
            // so a 32 GiB the file holds was chosen. It matches the disk cap only
            // when the file chose that too: on a desktop peer the disk key must
            // be in the file (a legacy file's old 32 GiB disk default was read as
            // unset, and an absent one deserializes to 32 GiB, not the desktop
            // default); on a gateway or hosted server an absent disk key is that
            // profile's own 32 GiB default. From format 3 the key is written only
            // when it differs from the disk cap, so a key the file sets is a
            // choice whatever disk cap the node now runs with.
            let storage_profile = MemoryProfile::from_roles(
                self.network_api.is_gateway || cfg.is_gateway,
                self.ws_api.hosted_mode.unwrap_or(cfg.ws_api.hosted_mode),
            );
            let storage_is_default = cfg.max_hosting_storage
                == crate::ring::LEGACY_FLAT_HOSTING_BUDGET_BYTES
                || !file_meta.values.contains_key("max-hosting-storage")
                || (file_meta.legacy
                    && cfg.max_hosting_storage == cfg.max_hosting_disk
                    && (storage_profile != MemoryProfile::Desktop
                        || file_meta.values.contains_key("max-hosting-disk")));
            if !storage_is_default {
                self.max_hosting_storage
                    .get_or_insert(cfg.max_hosting_storage);
            }
            // #4683 disk-budget sizing knobs — persisted, so merge them back from
            // the file (the #3890/#4275 silent-revert class).
            self.hosting_disk_pct.get_or_insert(cfg.hosting_disk_pct);
            // Merged only when the file sets it: an absent key deserializes to
            // the serde default (the old 32 GiB), which is not this node's
            // default on a desktop peer (`resolved_defaults`). A legacy file's
            // old 32 GiB on a desktop peer was already read as unset
            // (`STALE_DEFAULTS`), as was any value equal to the node's own
            // default in a file below `PRESENCE_CONFIG_FORMAT`.
            if file_meta.values.contains_key("max-hosting-disk") {
                self.max_hosting_disk.get_or_insert(cfg.max_hosting_disk);
            }
            self.hosting_mem_share.get_or_insert(cfg.hosting_mem_share);
            // #4968. `cfg.enable_event_log` is itself an Option, so an older
            // config.toml with no such key merges as `None` and leaves the
            // mode-dependent default intact rather than pinning `false`.
            if let Some(persisted) = cfg.enable_event_log {
                self.enable_event_log.get_or_insert(persisted);
            }
            self.per_user_secret_quota_bytes
                .get_or_insert(cfg.per_user_secret_quota_bytes);
            self.local_delegate_secret_quota_bytes
                .get_or_insert(cfg.local_delegate_secret_quota_bytes);
            self.per_user_inactive_ttl_secs
                .get_or_insert(cfg.per_user_inactive_ttl_secs);
            self.inactive_user_sweep_interval_secs
                .get_or_insert(cfg.inactive_user_sweep_interval_secs);
            // #4864 and desktop-memory-profile upgrade migration:
            // 1. An existing node whose config.toml was auto-written on a >12 GiB
            //    box carries the old 1.5 GiB clamp (1_610_612_736).
            // 2. An existing non-gateway, non-hosted desktop peer whose config.toml
            //    was auto-written before desktop memory profiles carries the old
            //    full-RAM auto-derived default (`default_module_cache_budget_bytes()`).
            //    Omitting the key in config.toml also deserializes to that serde
            //    default before merge.
            // 3. A desktop peer (or `freenet local` run) promoted to a gateway or
            //    hosted-mode server carries the persisted Desktop auto-default
            //    (`64 MiB`) alongside `!cfg.is_gateway && !cfg.ws_api.hosted_mode`.
            // Treat these auto-derived sentinels as unset during file merge so
            // build() re-derives them for the node's effective MemoryProfile.
            // CLI/env explicit values are parsed into `self` BEFORE this file
            // merge, so they always win. Any other persisted value is an explicit
            // operator choice and is preserved unchanged. Accepted edge (same
            // trade-off as #4864): an operator who explicitly persists the exact
            // old auto-default byte value on a Desktop peer (e.g. 4 GiB on a
            // >=32 GiB workstation) without passing CLI/env on restart is
            // indistinguishable from an upgrading pre-profile peer and will be
            // re-derived.
            let persisted_profile =
                MemoryProfile::from_roles(cfg.is_gateway, cfg.ws_api.hosted_mode);
            let effective_profile = MemoryProfile::from_roles(
                self.network_api.is_gateway,
                self.ws_api.hosted_mode.unwrap_or(false),
            );
            const OLD_AUTO_MODULE_CACHE_BUDGET_SENTINEL: usize = 1_610_612_736;
            let desktop_auto_default =
                crate::wasm_runtime::default_module_cache_budget_bytes_for_profile(
                    MemoryProfile::Desktop,
                );
            // Values 1 and 3 can be written defaults only in a file below
            // `PRESENCE_CONFIG_FORMAT`; in a later file they are choices
            // (#6675). Value 2 is also what an ABSENT key deserializes to, so
            // it is re-derived for any file that does not set it.
            let module_cache_key_set = file_meta.values.contains_key("module-cache-budget-bytes");
            let is_old_auto_default = (file_legacy
                && cfg.module_cache_budget_bytes == OLD_AUTO_MODULE_CACHE_BUDGET_SENTINEL)
                || ((file_legacy || !module_cache_key_set)
                    && effective_profile == MemoryProfile::Desktop
                    && cfg.module_cache_budget_bytes
                        == crate::wasm_runtime::default_module_cache_budget_bytes())
                || (file_legacy
                    && persisted_profile == MemoryProfile::Desktop
                    && effective_profile == MemoryProfile::Server
                    && cfg.module_cache_budget_bytes == desktop_auto_default);
            if !is_old_auto_default {
                self.module_cache_budget_bytes
                    .get_or_insert(cfg.module_cache_budget_bytes);
            }
            // A legacy `off` was read as unset (`STALE_DEFAULTS`; see
            // `file_compile_isolation`), so `cfg` no longer holds it. Noted
            // only when nothing else chose a mode: a CLI flag or environment
            // value makes the file's value irrelevant.
            compile_isolation_legacy_off =
                file_meta.stale.iter().any(|key| key == "compile-isolation")
                    && self.compile_isolation.is_none();
            // Likewise the old 32 GiB `max-hosting-disk` on a desktop peer.
            hosting_disk_legacy_default =
                file_meta.stale.iter().any(|key| key == "max-hosting-disk")
                    && self.max_hosting_disk.is_none();
            if let Some(mode) = cfg.compile_isolation {
                self.compile_isolation.get_or_insert(mode);
            }
            self.shutdown_drain_secs
                .get_or_insert(cfg.shutdown_drain_secs);
            self.max_blocking_threads
                .get_or_insert(cfg.max_blocking_threads);
            self.config_paths.merge(cfg.config_paths.as_ref().clone());
            // `telemetry-enabled` is resolved from `file_values` below
            // (`resolve_telemetry_enabled`), where a key the file read as unset
            // is absent rather than holding the serde default.
            // Stale pre-format-3 plain-HTTP defaults are stripped from
            // `file_meta.values` by `STALE_DEFAULTS`, so checking presence here
            // re-derives legacy defaults to HTTPS while keeping any explicit
            // format-3+ or custom endpoint (#6516, #6675).
            if self.telemetry.endpoint.is_none()
                && file_meta.values.contains_key("telemetry-endpoint")
            {
                self.telemetry
                    .endpoint
                    .get_or_insert(cfg.telemetry.endpoint);
            }
            file_telemetry_prompted = cfg.telemetry.prompted;
            self.telemetry
                .transport_snapshot_interval_secs
                .get_or_insert(cfg.telemetry.transport_snapshot_interval_secs);
            // reference-ping-enabled defaults to false via clap; override
            // if the config file sets it to true. The inverse direction
            // doesn't need handling — the clap default is already false.
            if cfg.telemetry.reference_ping_enabled {
                self.telemetry.reference_ping_enabled = true;
            }
            // iface-tx-enabled: same one-directional override as
            // reference-ping (clap default is already false).
            if cfg.telemetry.iface_tx_enabled {
                self.telemetry.iface_tx_enabled = true;
            }
            // Kept separate from the telemetry merge above on purpose: the two
            // features are independent. Unlike reference-ping/iface-tx this
            // merge is bidirectional — `--otel-telemetry-enabled=false` parses
            // to `Some(false)` and must override a config.toml that says true.
            self.otel.enabled.get_or_insert(cfg.otel.enabled);
            if let Some(endpoint) = cfg.otel.endpoint {
                self.otel.endpoint.get_or_insert(endpoint);
            }
            // Always emitted (non-Option in OtelConfig), so merge
            // unconditionally; the CLI value still wins via get_or_insert.
            self.otel.auth_mode.get_or_insert(cfg.otel.auth_mode);
            config_read_fallback = file_meta.read_fallback;
            file_values = file_meta.values;
        }

        // Validate the effective config (CLI + values merged from config.toml).
        // After the merge so a gateway role restored from the file is still
        // checked for its public address/port, not silently armed (#4275).
        self.network_api.validate()?;

        let mode = self.mode.unwrap_or(OperationMode::Network);
        let config_paths = self.config_paths.build(self.id.as_deref())?;

        let secrets = self.secrets.build(Some(&config_paths.secrets_dir(mode)))?;

        let peer_id = self
            .network_api
            .public_address
            .zip(self.network_api.public_port)
            .map(|(addr, port)| {
                PeerId::new(
                    secrets.transport_keypair.public().clone(),
                    (addr, port).into(),
                )
            });
        let gateways_file = config_paths.config_file_dir(mode).join("gateways.toml");

        // #5552: an explicitly empty list reads like a request for isolation,
        // but without --skip-load-from-network the network's gateway list
        // replaces it and the node joins the network. Recorded, NOT logged:
        // `build()` runs before the tracing subscriber is installed, so
        // `Config::log_ignored_empty_gateways_file` reports it. Do NOT move
        // the message back into `build()`.
        let ignored_empty_gateways_file = (mode == OperationMode::Network
            && !self.network_api.skip_load_from_network
            && gateways_file_is_empty_list(&gateways_file))
        .then(|| gateways_file.clone());

        // In Local mode, skip all gateway loading since we don't connect to external peers
        let remotely_loaded_gateways = if mode == OperationMode::Local {
            Gateways::default()
        } else if !self.network_api.skip_load_from_network {
            match load_gateways_from_index(gateways_index, &config_paths.secrets_dir).await {
                Ok(load) => {
                    let cache = fs::read_to_string(&gateways_file)
                        .ok()
                        .and_then(|content| parse_gateways_toml(&content, "gateways.toml").ok())
                        .map(|cache| cache.gateways)
                        .unwrap_or_default();
                    keep_cached_entries_for_unusable(load.gateways, &load.unusable, &cache)
                }
                Err(error) => {
                    tracing::error!(
                        error = %error,
                        index = gateways_index,
                        "Failed to load gateways from index"
                    );
                    Gateways::default()
                }
            }
        } else if let Some(gateways) = self.network_api.gateways {
            let gateways = gateways
                .into_iter()
                .map(|cfg| {
                    let cfg = serde_json::from_str::<InlineGwConfig>(&cfg)?;
                    Ok::<_, anyhow::Error>(GatewayConfig {
                        address: Address::HostAddress(cfg.address),
                        public_key_path: cfg.public_key_path,
                        location: cfg.location,
                        native: false,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            Gateways { gateways }
        } else {
            Gateways::default()
        };

        // Pre-compute whether --gateway entries are available. This is checked in
        // the file-load error path below to avoid failing with "no gateways" when
        // CLI entries will be merged after the main gateway resolution block.
        let has_cli_gateways = self
            .network_api
            .gateway
            .as_ref()
            .is_some_and(|v| !v.is_empty());

        // Decide which gateways to use based on whether we fetched from network
        let gateways = if mode == OperationMode::Local {
            // In Local mode, start with empty gateways — no external connections.
            // Note: --gateway entries are intentionally merged after this block
            // (unlike the hidden --gateways flag which is discarded here) so that
            // test harnesses can inject specific gateway addresses in Local mode.
            Gateways { gateways: vec![] }
        } else if !self.network_api.skip_load_from_network
            && !remotely_loaded_gateways.gateways.is_empty()
        {
            // When we successfully fetch gateways from the network, replace local ones entirely
            // This ensures users always use the current active gateways
            // TODO: This behavior will likely change once we release a stable version

            // #4275: warn about locally-cached gateways the remote index no
            // longer lists (e.g. a peer pinned via --gateway) before discarding
            // them. The remote index still wins; --skip-load-from-network keeps
            // a custom peer set.
            if let Ok(content) = fs::read_to_string(&gateways_file) {
                if let Ok(local_cache) = parse_gateways_toml(&content, "gateways.toml") {
                    let dropped = gateways_dropped_by_remote_replace(
                        &local_cache.gateways,
                        &remotely_loaded_gateways.gateways,
                    );
                    if !dropped.is_empty() {
                        tracing::warn!(
                            dropped = ?dropped,
                            file = ?gateways_file,
                            "Remote gateway index does not list {} locally-cached \
                             gateway(s); they will be discarded. If you pinned them \
                             manually, run with --skip-load-from-network to keep a \
                             custom peer set.",
                            dropped.len()
                        );
                    }
                }
            }

            tracing::info!(
                gateway_count = remotely_loaded_gateways.gateways.len(),
                "Replacing local gateways with gateways from remote index"
            );

            // Save the updated gateways to the local file for next time
            if let Err(e) = remotely_loaded_gateways.save_to_file(&gateways_file) {
                tracing::warn!(
                    error = %e,
                    file = ?gateways_file,
                    "Failed to save updated gateways to file"
                );
            }

            remotely_loaded_gateways
        } else if self.network_api.skip_load_from_network && self.network_api.is_gateway {
            // When skip_load_from_network is set for a gateway, run fully isolated.
            // Don't connect to any other gateways - this enables isolated test networks
            // where the test gateway doesn't mesh with production.
            if remotely_loaded_gateways.gateways.is_empty() {
                tracing::info!(
                    "Gateway running in isolated mode (skip_load_from_network), not connecting to other gateways"
                );
                Gateways { gateways: vec![] }
            } else {
                // Inline gateways were provided via --gateways flag, use those
                remotely_loaded_gateways
            }
        } else if self.network_api.skip_load_from_network && has_cli_gateways {
            // #3980: Strict additive --gateway semantics under
            // skip_load_from_network. When the user explicitly passes
            // --gateway, treat the CLI entries (plus any --gateways inline
            // JSON entries resolved into `remotely_loaded_gateways` above)
            // as the complete bootstrap set: do NOT merge in the on-disk
            // gateways.toml cache (which on a default install lists public
            // production peers like nova/vega). The explicit --gateway
            // entries are merged below.
            //
            // When --gateway is NOT supplied under skip_load_from_network,
            // the on-disk gateways.toml is still read (next branch). This
            // preserves the contract used by isolated test harnesses
            // (e.g. freenet-test-network's Docker NAT setup) that
            // pre-populate gateways.toml in a custom --config-dir.
            tracing::info!(
                "skip_load_from_network with --gateway entries: \
                 ignoring on-disk gateways.toml; using only CLI-supplied gateways"
            );
            // Returning `remotely_loaded_gateways` (empty or populated from
            // --gateways JSON) preserves the precedence contract documented
            // below at the --gateway merge step.
            remotely_loaded_gateways
        } else {
            // Either skip_load_from_network is set (use local file only), or the
            // remote fetch failed and we need to fall back to the local cache.
            let remote_fetch_failed = !self.network_api.skip_load_from_network
                && remotely_loaded_gateways.gateways.is_empty();

            if remote_fetch_failed {
                tracing::warn!(
                    file = ?gateways_file,
                    "Remote gateway fetch failed, falling back to local cache"
                );
            }

            // The compiled-in list stands in for the remote index, so it is
            // used exactly when the index was asked and gave nothing — never
            // under --skip-load-from-network, whose isolated networks must not
            // learn the production gateways. It is merged after the cache
            // below, so a cached entry wins on an address collision.
            //
            // A cached entry wins even if the compiled-in key for the same
            // address is newer: the cache usually came from a live fetch (or
            // from an earlier offline boot, whose fallback key file this call
            // rewrites anyway), and a stale key costs only that one gateway's
            // handshake. Local mode never
            // reaches this branch.
            let fallback = if remote_fetch_failed {
                compiled_fallback_gateways(fallback_gateways, &config_paths.secrets_dir(mode))
            } else {
                Gateways::default()
            };

            let mut gateways = match File::open(&*gateways_file) {
                Ok(mut file) => {
                    let mut content = String::new();
                    file.read_to_string(&mut content)?;
                    parse_gateways_toml(&content, "gateways.toml").map_err(|e| {
                        std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
                    })?
                }
                Err(err) => {
                    // A gateway is allowed to start with an empty bootstrap
                    // list (an isolated gateway is a valid configuration), so
                    // exempt `is_gateway` nodes from this guard. A gateway
                    // started with `--is-gateway --public-network-address X
                    // --network-port Y` (and no `--public-network-port`) has
                    // `peer_id == None`, because `peer_id` is derived from
                    // `public_address.zip(public_port)` above. Keying the guard
                    // on `peer_id.is_none()` alone would therefore wrongly
                    // reject such a gateway on first boot when the remote index
                    // is unreachable, no on-disk gateways.toml exists, and no
                    // `--gateway`/`--gateways` is supplied. See issue #4268.
                    //
                    // The original `peer_id.is_none()` condition is preserved:
                    // a non-gateway peer that DOES have a public identity
                    // (`--public-network-address` + `--public-network-port`, so
                    // `peer_id == Some`) is still allowed to initialize as a
                    // disjoint bootstrap node with no gateways (see the
                    // "initializing disjoint gateway" warning below). Only a
                    // non-gateway with no public identity and no gateways is
                    // rejected, as before.
                    if peer_id.is_none()
                        && !self.network_api.is_gateway
                        && mode == OperationMode::Network
                        && remotely_loaded_gateways.gateways.is_empty()
                        && fallback.gateways.is_empty()
                        && !has_cli_gateways
                    {
                        let hint = if remote_fetch_failed {
                            "Cannot initialize node without gateways. \
                             The remote gateway index could not be reached and no \
                             local cache exists yet. Check your network connection \
                             and firewall settings, then try again."
                        } else {
                            "Cannot initialize node without gateways"
                        };
                        tracing::error!(
                            file = ?gateways_file,
                            error = %err,
                            remote_fetch_failed,
                            "{hint}"
                        );

                        return Err(anyhow::Error::new(std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            hint,
                        )));
                    }
                    if remotely_loaded_gateways.gateways.is_empty() && fallback.gateways.is_empty()
                    {
                        tracing::warn!("No gateways file found, initializing disjoint gateway");
                    }
                    Gateways { gateways: vec![] }
                }
            };

            if !remotely_loaded_gateways.gateways.is_empty() {
                gateways.merge_and_deduplicate(remotely_loaded_gateways);
            }

            if !fallback.gateways.is_empty() {
                let before = gateways.gateways.len();
                gateways.merge_and_deduplicate(fallback);
                let added = gateways.gateways.len() - before;
                if added > 0 {
                    tracing::info!(
                        added,
                        total = gateways.gateways.len(),
                        "Remote gateway index unavailable; added compiled-in fallback gateways"
                    );
                }
            }

            gateways
        };

        // Merge any --gateway entries into the gateway list (runs in all modes,
        // including Local, so test harnesses can inject specific gateways).
        // User-specified gateways take precedence: they are inserted first,
        // so file-loaded duplicates (by address) are skipped.
        //
        // Precedence when both --gateways (hidden JSON) and --gateway are set:
        // --gateways entries are resolved above and become `gateways`; --gateway
        // entries are prepended here, so on address collision --gateway wins.
        let mut gateways = gateways;
        if let Some(cli_entries) = self.network_api.gateway {
            let secrets_dir = config_paths.secrets_dir(mode);

            // Clean up stale key files from previous runs
            if let Ok(entries) = fs::read_dir(&secrets_dir) {
                for entry in entries.flatten() {
                    if entry
                        .file_name()
                        .to_str()
                        .is_some_and(|n| n.starts_with("cli_gw_") && n.ends_with(".pub"))
                    {
                        if let Err(e) = fs::remove_file(entry.path()) {
                            tracing::debug!(
                                error = %e,
                                file = ?entry.path(),
                                "Failed to remove stale CLI gateway key file"
                            );
                        }
                    }
                }
            }

            let mut cli_gateways = Gateways { gateways: vec![] };
            let mut seen_addrs = HashSet::new();
            for entry in &cli_entries {
                match parse_gateway(entry, &secrets_dir) {
                    Ok(gw) => {
                        if !seen_addrs.insert(gw.address.clone()) {
                            tracing::warn!(
                                address = ?gw.address,
                                "Skipping duplicate --gateway address"
                            );
                            continue;
                        }
                        tracing::info!(
                            address = ?gw.address,
                            "Adding user-specified gateway via --gateway"
                        );
                        cli_gateways.gateways.push(gw);
                    }
                    Err(e) => {
                        return Err(anyhow::anyhow!(
                            "Failed to parse --gateway \"{entry}\": {e}"
                        ));
                    }
                }
            }
            // CLI-specified gateways go first so they win deduplication
            cli_gateways.merge_and_deduplicate(gateways);
            gateways = cli_gateways;
        }

        // --- client (HTTP/WebSocket) API exposure ---------------------------
        // Resolved before the `Config` literal so the bind address, the host
        // allowlist and the hosted-mode flag are all in scope together: the
        // exposure warning below needs all three, and the auto-widen decision
        // needs to be logged, which a struct-literal field initializer cannot
        // do cleanly.
        let ws_api_allowed_hosts = self.ws_api.allowed_host.clone().unwrap_or_default();
        let ws_api_hosted_mode = self.ws_api.hosted_mode.unwrap_or(false);
        let (ws_api_address, ws_api_address_source) = resolve_ws_api_address(
            mode,
            self.ws_api.address,
            cidrs_granted_this_boot.as_deref(),
            dropped_persisted_wildcard,
        );
        // Recorded, NOT logged: `build()` runs before `set_logger`, so anything
        // emitted here has no subscriber. `Config::log_client_api_exposure()`
        // reports it after the subscriber exists. See `WsApiExposure`.
        let ws_api_exposure = WsApiExposure {
            source: ws_api_address_source,
            // Recorded when the re-derivation actually MOVED the bind, in
            // either direction; `log_client_api_exposure` picks the message
            // from which way it went. A value that re-derives to itself (the
            // steady state from boot 2 onward) is not reported at all, because
            // re-announcing an unchanged bind every boot is how a log line gets
            // tuned out.
            dropped_persisted_address: dropped_persisted_wildcard
                .filter(|persisted| *persisted != ws_api_address),
        };
        // Desktop peers default to a 5 GiB aggregate disk cap, gateways and
        // hosted servers to 32 GiB. An explicit `max-hosting-storage` larger
        // than the profile default leaves an unset disk cap at the 32 GiB
        // every profile had before, so the state cap the operator chose runs
        // exactly as it did on earlier releases: under a disk cap that also
        // holds code and compile cache, never one cut to it, and bounded at
        // 32 GiB as it always was. `max_hosting_storage` defaults to the
        // resolved disk cap so state tracks the disk budget unless the
        // operator caps it.
        let resolved_max_hosting_disk = self.max_hosting_disk.unwrap_or_else(|| {
            let profile_default =
                crate::ring::default_max_hosting_disk_bytes_for_profile(MemoryProfile::from_roles(
                    self.network_api.is_gateway,
                    self.ws_api.hosted_mode.unwrap_or(false),
                ));
            if self.max_hosting_storage.unwrap_or(0) > profile_default {
                profile_default.max(crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES)
            } else {
                profile_default
            }
        });
        let pending_telemetry_dir = config_paths.config_dir();
        let mut this = Config {
            mode,
            peer_id,
            network_api: NetworkApiConfig {
                // The same default in both modes: Local mode never binds the
                // P2P socket, so its value only ever reached config.toml, where
                // the next network boot read it back (#5798).
                address: self.network_api.address.unwrap_or_else(|| {
                    match dropped_persisted_network_loopback {
                        Some(IpAddr::V4(_)) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                        _ => default_listening_address(),
                    }
                }),
                port: self
                    .network_api
                    .network_port
                    .unwrap_or_else(default_network_api_port),
                public_address: self.network_api.public_address,
                public_port: self.network_api.public_port,
                ignore_protocol_version: self.network_api.ignore_protocol_checking,
                bandwidth_limit: self.network_api.bandwidth_limit,
                total_bandwidth_limit: self.network_api.total_bandwidth_limit,
                min_bandwidth_per_connection: self.network_api.min_bandwidth_per_connection,
                blocked_addresses: self
                    .network_api
                    .blocked_addresses
                    .map(|addrs| addrs.into_iter().collect()),
                event_loop_channel_capacity: self
                    .network_api
                    .event_loop_channel_capacity
                    .unwrap_or_else(default_event_loop_channel_capacity),
                transient_budget: self
                    .network_api
                    .transient_budget
                    .unwrap_or(DEFAULT_TRANSIENT_BUDGET),
                transient_ttl_secs: self
                    .network_api
                    .transient_ttl_secs
                    .unwrap_or(DEFAULT_TRANSIENT_TTL_SECS),
                min_connections: self
                    .network_api
                    .min_connections
                    .unwrap_or(DEFAULT_MIN_CONNECTIONS),
                max_connections: {
                    let resolved_min = self
                        .network_api
                        .min_connections
                        .unwrap_or(DEFAULT_MIN_CONNECTIONS);
                    let role_default = if self.network_api.is_gateway {
                        DEFAULT_GATEWAY_MAX_CONNECTIONS
                    } else {
                        DEFAULT_MAX_CONNECTIONS
                    }
                    .max(resolved_min);
                    self.network_api.max_connections.unwrap_or(role_default)
                },
                streaming_threshold: self
                    .network_api
                    .streaming_threshold
                    .unwrap_or_else(default_streaming_threshold),
                ledbat_min_ssthresh: self
                    .network_api
                    .ledbat_min_ssthresh
                    .or_else(default_ledbat_min_ssthresh),
                congestion_control: self
                    .network_api
                    .congestion_control
                    .clone()
                    .unwrap_or_else(default_congestion_control),
                bbr_startup_rate: self.network_api.bbr_startup_rate,
                transport_quic: self.network_api.transport_quic.clone(),
                quic_max_paths: self.network_api.quic_max_paths.clone(),
                quic_data_percent: self.network_api.quic_data_percent.clone(),
                quic_floor_gate_percent: self.network_api.quic_floor_gate_percent.clone(),
                quic_ignore_crash_breaker: self
                    .network_api
                    .quic_ignore_crash_breaker
                    .unwrap_or(false),
                skip_load_from_network: self.network_api.skip_load_from_network,
                dropped_persisted_loopback: dropped_persisted_network_loopback,
                ignored_empty_gateways_file,
            },
            ws_api: WebsocketApiConfig {
                address: ws_api_address,
                port: self.ws_api.ws_api_port.unwrap_or(default_ws_api_port()),
                token_ttl_seconds: self
                    .ws_api
                    .token_ttl_seconds
                    .unwrap_or(default_token_ttl_seconds()),
                token_cleanup_interval_seconds: self
                    .ws_api
                    .token_cleanup_interval_seconds
                    .unwrap_or(default_token_cleanup_interval_seconds()),
                allowed_hosts: ws_api_allowed_hosts,
                allowed_source_cidrs: self
                    .ws_api
                    .allowed_source_cidrs
                    .as_ref()
                    .map(|cidrs| {
                        cidrs
                            .iter()
                            .map(|s| {
                                let net = s.parse::<ipnet::IpNet>().map_err(|e| {
                                    anyhow::anyhow!(
                                        "invalid CIDR `{s}` in allowed-source-cidrs: {e}"
                                    )
                                })?;
                                crate::server::validate_source_cidr(&net).map_err(|msg| {
                                    anyhow::anyhow!("allowed-source-cidrs: {msg}")
                                })?;
                                Ok::<_, anyhow::Error>(net)
                            })
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .transpose()?
                    .unwrap_or_default(),
                hosted_mode: ws_api_hosted_mode,
                per_user_op_rate_limit: self
                    .ws_api
                    .per_user_op_rate_limit
                    .unwrap_or_else(default_per_user_op_rate_limit),
                per_user_op_burst: self
                    .ws_api
                    .per_user_op_burst
                    .unwrap_or_else(default_per_user_op_burst),
                per_user_export_min_interval_secs: self
                    .ws_api
                    .per_user_export_min_interval_secs
                    .unwrap_or_else(default_per_user_export_min_interval_secs),
                hosted_max_active_users: self
                    .ws_api
                    .hosted_max_active_users
                    .unwrap_or_else(default_hosted_max_active_users),
                custom_domain_targets: self
                    .ws_api
                    .custom_domain_targets
                    .clone()
                    .unwrap_or_default(),
                identity_handoff_source: self.ws_api.identity_handoff_source.clone(),
                identity_handoff_origins: self
                    .ws_api
                    .identity_handoff_origins
                    .clone()
                    .unwrap_or_default(),
                // Runtime-only: resolve the secrets dir for this mode so the WS
                // serve layer can stamp per-user activity markers (#4561).
                secrets_dir: config_paths.secrets_dir(mode),
                // Runtime-only: resolve the unpacked-webapp cache so the HTTP
                // layer knows which directory its LRU sweep may delete from.
                webapp_cache_dir: default_webapp_cache_dir(),
                // Runtime-only: this boot's exposure decision, replayed by
                // `Config::log_client_api_exposure()` once logging exists.
                exposure: ws_api_exposure,
            },
            secrets,
            log_level: self.log_level.unwrap_or(tracing::log::LevelFilter::Info),
            config_paths: Arc::new(config_paths),
            gateways: gateways.gateways.clone(),
            is_gateway: self.network_api.is_gateway,
            location: self.network_api.location,
            max_blocking_threads: self
                .max_blocking_threads
                .unwrap_or_else(default_max_blocking_threads),
            // Passed through un-resolved on purpose: `None` must stay `None` so
            // `Config::event_log_enabled` can apply the mode-dependent default
            // (ON in Local, OFF in Network) and an upgrading local node whose
            // config.toml predates this key keeps its log.
            enable_event_log: self.enable_event_log,
            max_hosting_storage: self
                .max_hosting_storage
                .unwrap_or(resolved_max_hosting_disk),
            hosting_disk_pct: self
                .hosting_disk_pct
                .unwrap_or(crate::ring::DEFAULT_HOSTING_DISK_PCT),
            max_hosting_disk: resolved_max_hosting_disk,
            hosting_mem_share: self
                .hosting_mem_share
                .unwrap_or(crate::ring::DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE),
            per_user_secret_quota_bytes: self
                .per_user_secret_quota_bytes
                .unwrap_or(crate::wasm_runtime::DEFAULT_PER_USER_SECRET_QUOTA_BYTES as u64),
            local_delegate_secret_quota_bytes: self
                .local_delegate_secret_quota_bytes
                .unwrap_or(crate::wasm_runtime::DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES),
            per_user_inactive_ttl_secs: self
                .per_user_inactive_ttl_secs
                .unwrap_or(default_per_user_inactive_ttl_secs()),
            inactive_user_sweep_interval_secs: {
                // `0` means "use the default" (an interval of 0 is meaningless —
                // the sweep would otherwise floor it to 1s and hammer the disk).
                // Remap here so the resolved value always reflects the documented
                // semantics, rather than relying on a downstream `.max(1)`.
                let v = self
                    .inactive_user_sweep_interval_secs
                    .unwrap_or(default_inactive_user_sweep_interval_secs());
                if v == 0 {
                    default_inactive_user_sweep_interval_secs()
                } else {
                    v
                }
            },
            module_cache_budget_bytes: self.module_cache_budget_bytes.unwrap_or_else(|| {
                let profile = MemoryProfile::from_roles(
                    self.network_api.is_gateway,
                    self.ws_api.hosted_mode.unwrap_or(false),
                );
                crate::wasm_runtime::default_module_cache_budget_bytes_for_profile(profile)
            }),
            compile_isolation: self.compile_isolation,
            config_format: CONFIG_FORMAT,
            shutdown_drain_secs: self
                .shutdown_drain_secs
                .unwrap_or_else(default_shutdown_drain_secs),
            disable_auto_update: self.disable_auto_update,
            compile_isolation_legacy_off,
            // Noted only when the cap actually fell: an explicit state cap
            // above the profile default keeps the old 32 GiB.
            hosting_disk_legacy_default: hosting_disk_legacy_default
                && resolved_max_hosting_disk < crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES,
            config_read_fallback,
            persist_failed: None,
            telemetry: {
                // On a fresh install, install.sh / install.ps1 may have recorded
                // the user's interactive answer in `telemetry-preference.toml`
                // before `config.toml` existed. Apply it once as the initial
                // file preference (still overridden by CLI/env).
                if !read_a_config_file
                    && mode == OperationMode::Network
                    && let Some((pref_enabled, pref_prompted)) =
                        read_pending_telemetry_preference(&pending_telemetry_dir)
                {
                    file_values.insert(
                        TELEMETRY_ENABLED_KEY.to_string(),
                        toml::Value::Boolean(pref_enabled),
                    );
                    if pref_prompted {
                        file_telemetry_prompted = true;
                        file_values.insert(
                            TELEMETRY_PROMPTED_KEY.to_string(),
                            toml::Value::Boolean(true),
                        );
                    }
                }
                let file_enabled = file_values
                    .get(TELEMETRY_ENABLED_KEY)
                    .and_then(toml::Value::as_bool);
                let enabled = resolve_telemetry_enabled(
                    self.telemetry.enabled,
                    file_enabled,
                    default_telemetry_enabled(),
                );
                let saved_enabled = match (file_enabled, self.telemetry.enabled) {
                    (Some(stored), Some(cli)) => stored && cli,
                    (Some(stored), None) => stored,
                    (None, Some(cli)) => cli,
                    (None, None) => default_telemetry_enabled(),
                };
                TelemetryConfig {
                    enabled,
                    endpoint: self
                        .telemetry
                        .endpoint
                        .unwrap_or_else(|| DEFAULT_TELEMETRY_ENDPOINT.to_string()),
                    transport_snapshot_interval_secs: self
                        .telemetry
                        .transport_snapshot_interval_secs
                        .unwrap_or_else(default_transport_snapshot_interval_secs),
                    // Test environments are identified by the --id flag, which is used for
                    // simulated networks and integration tests. We disable telemetry in these
                    // environments to avoid flooding the collector with test data.
                    is_test_environment: self.id.is_some(),
                    reference_ping_enabled: self.telemetry.reference_ping_enabled,
                    iface_tx_enabled: self.telemetry.iface_tx_enabled,
                    prompted: file_telemetry_prompted,
                    saved_enabled,
                    overridden_by_cli_or_env: self.telemetry.enabled.is_some(),
                }
            },
            otel: OtelConfig {
                enabled: self.otel.enabled.unwrap_or(false),
                endpoint: self.otel.endpoint,
                auth_mode: self.otel.auth_mode.unwrap_or_default(),
                // Same --id rule as telemetry: simulated networks and
                // integration tests must not ship data to a collector.
                is_test_environment: self.id.is_some(),
            },
        };

        // A local node's own config dir may not exist yet (#6779), and the
        // config dir may be read-only.
        let config_dir_ready = match fs::create_dir_all(this.config_file_dir()) {
            Ok(()) => Ok(()),
            Err(e) if read_a_config_file => Err(format!(
                "could not create {}: {e}",
                this.config_file_dir().display()
            )),
            Err(e) => return Err(e.into()),
        };
        // Only persist gateways when they were fetched from the remote index.
        // When skip_load_from_network is set (local test networks), the gateways.toml
        // is managed externally and should not be overwritten.
        //
        // Never write an empty list (#5552). The node would otherwise create
        // one itself on `freenet local`, or on a first-boot gateway or public
        // peer with the index unreachable, and, before local mode had its own
        // directory (#6779), overwrite a network node's list when no
        // `--gateway` was given. (Local mode with `--gateway X` still writes `[X]`.) An empty
        // file on disk is therefore normally operator-made, though an older
        // `freenet local` may have written one. Nothing reads the file
        // expecting it to exist: a missing file already loads as an empty list.
        if config_dir_ready.is_ok()
            && !self.network_api.skip_load_from_network
            && !gateways.gateways.is_empty()
        {
            gateways.save_to_file(&gateways_file)?;
        }

        // Persist on first run (no file yet) or when the effective config
        // changed — e.g. the operator passed a new CLI flag — so config.toml
        // stays the source of truth (#4275). Comparing against the file's
        // current contents (written by the same serializer) keeps an unchanged
        // restart a no-op, so operator hand-edits survive. Only chosen
        // settings are written (#6675, `PRESENCE_CONFIG_FORMAT`), so a later
        // release can change the defaults of the rest.
        // A local-mode node writes its own file, never the one the network
        // service reads (#6779, see `read_mode_config`).
        let config_path = this.config_file_dir().join("config.toml");
        // Seeding a local file from the shared one: the shared file's
        // `telemetry-enabled` is not copied, so lifting an opt-out there lifts
        // it here too (applied below on every boot). One given on this
        // command line or in the environment is the local node's own and is
        // saved as for any other setting.
        let seeding_local_file = this.mode == OperationMode::Local
            && read_a_config_file
            && local_config_dir_with_file(&this.config_dir(), Some(OperationMode::Local)).is_none();
        let new_config_toml = if seeding_local_file {
            let mut seed = this.clone();
            seed.telemetry.enabled =
                cli_telemetry_enabled.unwrap_or_else(default_telemetry_enabled);
            let mut seed_values = file_values.clone();
            seed_values.remove(TELEMETRY_ENABLED_KEY);
            render_config_toml(&seed, &seed_values)?
        } else {
            render_config_toml(&this, &file_values)?
        };
        let current = std::fs::read_to_string(&config_path).ok();
        if let Err(e) = config_dir_ready {
            // Recorded, not logged: no subscriber exists yet.
            this.persist_failed = Some(e);
        } else if current.as_deref() != Some(new_config_toml.as_str()) {
            tracing::info!(path = ?config_path, "Persisting configuration");
            // Write to a per-process temp file and rename into place rather
            // than truncating config.toml directly. `File::create` +
            // `write_all` leaves a window where a concurrent reader (e.g.
            // another `freenet` process racing this one) can observe a
            // truncated or partially-written file; `rename` replaces the
            // destination atomically, so a reader always sees either the
            // old or the new complete content.
            //
            // The temp filename embeds this process's PID so two writers
            // racing `build()` concurrently (the wrapper's single-instance
            // guard only prevents two *wrapper* processes from launching a
            // node each — it doesn't stop e.g. a manually-run `freenet
            // network` from racing an already-supervised one) never share
            // the same temp file: each writes and fsyncs its own complete
            // copy before renaming, so the destination only ever receives
            // one writer's complete content, never an interleaved mix of
            // two. A shared temp filename would defeat this: both writers'
            // `File::create` + `write_all` calls could interleave on the
            // same underlying file before either renames.
            //
            // The extension ("toml.tmp", not "toml") keeps `read_config`'s
            // directory scan from ever picking a leftover up as a candidate
            // config file if a rename is interrupted before cleanup.
            let tmp_path = config_path.with_extension(format!("{}.toml.tmp", std::process::id()));
            let write = || -> std::io::Result<()> {
                let mut file = File::create(&tmp_path)?;
                file.write_all(new_config_toml.as_bytes())?;
                file.sync_all()?;
                drop(file);
                std::fs::rename(&tmp_path, &config_path)
            };
            match write() {
                Ok(()) => {}
                // A first write still fails the build: with no config file the
                // node would start from nothing on every boot.
                Err(e) if current.is_none() && !read_a_config_file => return Err(e.into()),
                // Rewriting an existing file is not worth refusing to start
                // over (a read-only config dir or file): the node runs with the
                // config resolved above, and the file is rewritten on a later
                // start that can write it.
                // Recorded, not logged: no subscriber exists yet.
                Err(e) => {
                    let _cleanup = std::fs::remove_file(&tmp_path);
                    this.persist_failed = Some(e.to_string());
                }
            }
        }

        if !read_a_config_file
            && this.mode == OperationMode::Network
            && this.persist_failed.is_none()
        {
            let pending = this.config_file_dir().join(TELEMETRY_PREFERENCE_FILE);
            if let Err(err) = std::fs::remove_file(&pending)
                && err.kind() != std::io::ErrorKind::NotFound
            {
                tracing::debug!(
                    path = %pending.display(),
                    error = %err,
                    "Failed to remove consumed telemetry preference file"
                );
            }
        }

        // A telemetry opt-out in the shared file applies to a local node on
        // every boot (#6779), as it did when local mode read that file. It is
        // never copied into the local file (see the seeding render above, and
        // this runs after the write), so lifting the opt-out in the shared
        // file turns telemetry back on here too. As for the node's own file
        // (#6785), a `telemetry-enabled` given on this command line or in the
        // environment decides this run instead.
        if this.mode == OperationMode::Local
            && cli_telemetry_enabled.is_none()
            && peek_telemetry_opt_out(&this.config_dir())
        {
            this.telemetry.enabled = false;
        }

        Ok(this)
    }
}

static LIVE_CONFIG_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Atomically patch only `total_bandwidth_limit` in an existing `config.toml`
/// without touching unrelated settings.
///
/// Refuses to synthesize a new partial `config.toml` if the file does not exist
/// (a partial file missing required `Config` fields would fail to parse on the
/// next boot). Removes `"total_bandwidth_limit"`, `"total-bandwidth-limit"`,
/// `"bandwidth_limit"`, and `"bandwidth-limit"` so a hand-edited kebab-case key
/// or legacy per-connection cap can never collide with or silently reactivate
/// behind the updated dashboard setting on restart. When `limit` is `None` (or
/// `Some(0)`), writes `total_bandwidth_limit = 0` so an explicit "Unlimited"
/// choice persists across restarts instead of falling back to
/// [`DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT`] (#6045). Writes to a PID+sequence
/// temp file (`*.toml.tmp`), fsyncs, and atomically renames into place,
/// removing the temp file if any step fails.
/// Process-wide lock serializing read-modify-write updates to `config.toml`
/// from live dashboard controls (bandwidth cap and telemetry preference) so
/// concurrent mutations cannot overwrite each other.
static LIVE_CONFIG_WRITE_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Write a rendered TOML document atomically via a PID+sequence temp file,
/// fsync, and rename, removing the temp file on failure.
fn write_toml_atomically(target_path: &std::path::Path, rendered: &str) -> std::io::Result<()> {
    if let Some(parent) = target_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let seq = LIVE_CONFIG_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp_path = target_path.with_extension(format!("{}.{}.toml.tmp", std::process::id(), seq));
    let write_res = (|| -> std::io::Result<()> {
        let mut file = File::create(&tmp_path)?;
        file.write_all(rendered.as_bytes())?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp_path, target_path)?;
        Ok(())
    })();
    if write_res.is_err()
        && let Err(rm_err) = std::fs::remove_file(&tmp_path)
        && rm_err.kind() != std::io::ErrorKind::NotFound
    {
        tracing::debug!(path = %tmp_path.display(), error = %rm_err, "Failed to clean up temp config file");
    }
    write_res
}

pub(crate) fn persist_total_bandwidth_limit(
    config_path: &std::path::Path,
    limit: Option<u64>,
) -> std::io::Result<()> {
    let _guard = LIVE_CONFIG_WRITE_LOCK.lock();
    let content = std::fs::read_to_string(config_path)?;
    let mut table: toml::Table = toml::from_str(&content)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

    table.remove("total_bandwidth_limit");
    table.remove("total-bandwidth-limit");
    table.remove("bandwidth_limit");
    table.remove("bandwidth-limit");
    // The key is now present, which marks it as the operator's choice in a
    // file of `PRESENCE_CONFIG_FORMAT` or later (#6675).

    let persisted = limit.unwrap_or(0);
    let signed = i64::try_from(persisted).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "bandwidth limit exceeds TOML integer range",
        )
    })?;
    table.insert(
        "total_bandwidth_limit".to_string(),
        toml::Value::Integer(signed),
    );

    let rendered = toml::to_string(&table)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    write_toml_atomically(config_path, &rendered)
}

/// Pending preference file written by `install.sh` / `install.ps1` on a fresh
/// install before `config.toml` exists. Consumed once on the first Network-mode
/// boot once `config.toml` is persisted (ignored and left intact by Local mode
/// or when persisting `config.toml` fails).
const TELEMETRY_PREFERENCE_FILE: &str = "telemetry-preference.toml";

/// Read a pending installer telemetry preference from `telemetry-preference.toml`,
/// returning `None` if the file is absent, unreadable, malformed, or lacks a
/// boolean `telemetry-enabled` entry.
fn read_pending_telemetry_preference(config_dir: &Path) -> Option<(bool, bool)> {
    let path = config_dir.join(TELEMETRY_PREFERENCE_FILE);
    let content = std::fs::read_to_string(&path).ok()?;
    let table: toml::Table = toml::from_str(&content).ok()?;
    let enabled = table.get(TELEMETRY_ENABLED_KEY)?.as_bool()?;
    let prompted = table
        .get(TELEMETRY_PROMPTED_KEY)
        .and_then(toml::Value::as_bool)
        .unwrap_or(false);
    Some((enabled, prompted))
}

/// Return whether the user has already answered or dismissed the telemetry
/// prompt (`telemetry-prompted = true` in `config.toml` or
/// `telemetry-preference.toml`). Used by `install.sh` and `install.ps1` so
/// reinstalls and upgrades do not re-prompt or overwrite a saved choice.
pub fn is_telemetry_prompted(config_dir: &std::path::Path) -> bool {
    for filename in ["config.toml", TELEMETRY_PREFERENCE_FILE] {
        let path = config_dir.join(filename);
        if let Ok(content) = std::fs::read_to_string(&path)
            && let Ok(table) = toml::from_str::<toml::Table>(&content)
            && table
                .get(TELEMETRY_PROMPTED_KEY)
                .and_then(toml::Value::as_bool)
                == Some(true)
        {
            return true;
        }
    }
    false
}

/// Atomically write `telemetry-enabled` (and optionally `telemetry-prompted`)
/// to `config.toml` if it already exists, or to `telemetry-preference.toml`
/// on a fresh install before the node has generated `config.toml` (#6516).
///
/// # Errors
/// Returns an error if an existing `config.toml` cannot be read or parsed as
/// TOML (`InvalidData`), or if creating, syncing, or renaming the temporary
/// file fails.
pub fn persist_telemetry_preference(
    config_dir: &std::path::Path,
    enabled: bool,
    prompted: bool,
) -> std::io::Result<()> {
    let _guard = LIVE_CONFIG_WRITE_LOCK.lock();
    let config_path = config_dir.join("config.toml");
    let (target_path, mut table) = if config_path.exists() {
        let content = std::fs::read_to_string(&config_path)?;
        let table: toml::Table = toml::from_str(&content)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        (config_path, table)
    } else {
        (
            config_dir.join(TELEMETRY_PREFERENCE_FILE),
            toml::Table::new(),
        )
    };

    table.remove("telemetry_enabled");
    table.insert(
        TELEMETRY_ENABLED_KEY.to_string(),
        toml::Value::Boolean(enabled),
    );
    if prompted {
        table.remove("telemetry_prompted");
        table.insert(
            TELEMETRY_PROMPTED_KEY.to_string(),
            toml::Value::Boolean(true),
        );
    }

    let rendered = toml::to_string(&table)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    write_toml_atomically(&target_path, &rendered)
}

mod serde_log_level_filter {
    use serde::{Deserialize, Deserializer, Serializer};
    use tracing::log::LevelFilter;

    pub fn parse_log_level_str<'a, D>(level: &str) -> Result<LevelFilter, D::Error>
    where
        D: serde::Deserializer<'a>,
    {
        Ok(match level.trim() {
            "off" | "Off" | "OFF" => LevelFilter::Off,
            "error" | "Error" | "ERROR" => LevelFilter::Error,
            "warn" | "Warn" | "WARN" => LevelFilter::Warn,
            "info" | "Info" | "INFO" => LevelFilter::Info,
            "debug" | "Debug" | "DEBUG" => LevelFilter::Debug,
            "trace" | "Trace" | "TRACE" => LevelFilter::Trace,
            s => return Err(serde::de::Error::custom(format!("unknown log level: {s}"))),
        })
    }

    pub fn serialize<S>(level: &LevelFilter, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let level = match level {
            LevelFilter::Off => "off",
            LevelFilter::Error => "error",
            LevelFilter::Warn => "warn",
            LevelFilter::Info => "info",
            LevelFilter::Debug => "debug",
            LevelFilter::Trace => "trace",
        };
        serializer.serialize_str(level)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<LevelFilter, D::Error>
    where
        D: Deserializer<'de>,
    {
        let level = String::deserialize(deserializer)?;
        parse_log_level_str::<D>(level.as_str())
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Config {
    /// Node operation mode.
    pub mode: OperationMode,
    #[serde(flatten)]
    pub network_api: NetworkApiConfig,
    #[serde(flatten)]
    pub ws_api: WebsocketApiConfig,
    #[serde(flatten)]
    pub secrets: Secrets,
    #[serde(with = "serde_log_level_filter", alias = "log-level")]
    pub log_level: tracing::log::LevelFilter,
    #[serde(flatten)]
    config_paths: Arc<ConfigPaths>,
    #[serde(skip)]
    pub(crate) peer_id: Option<PeerId>,
    #[serde(skip)]
    pub(crate) gateways: Vec<GatewayConfig>,
    #[serde(alias = "is-gateway")]
    pub(crate) is_gateway: bool,
    pub(crate) location: Option<f64>,
    /// Maximum number of threads for blocking operations (WASM execution, etc.).
    #[serde(
        default = "default_max_blocking_threads",
        alias = "max-blocking-threads"
    )]
    pub max_blocking_threads: usize,
    /// Optional cap in bytes for hosted contract *state*. Once exceeded, the
    /// unified hosting solver sheds the lowest-value unsubscribed contracts
    /// and reclaims their on-disk state. WASM code blobs and database overhead
    /// are tracked separately.
    ///
    /// Defaults to `max_hosting_disk` (5 GiB on a desktop peer, 32 GiB on a
    /// gateway or hosted server, `#6636`), and
    /// `recompute_effective_budget` tracks `disk_budget - wasm_bytes -
    /// compile_cache_bytes` up to this cap. It is written to `config.toml`
    /// only when chosen (config format 3), so restarts follow
    /// `--max-hosting-disk` unless the operator sets an explicit cap.
    #[serde(
        default = "default_max_hosting_storage",
        rename = "max-hosting-storage"
    )]
    pub max_hosting_storage: u64,
    /// Fraction (0.0-1.0) of the data-dir mount's Freenet-reachable capacity
    /// (`used + free`) used to size the aggregate disk budget (#4683, #6636).
    /// `recompute_effective_budget` subtracts non-state disk usage
    /// (`wasm_bytes + compile_cache_bytes`) from this disk budget to set the
    /// live state eviction ceiling. Default 0.5.
    #[serde(default = "default_hosting_disk_pct", rename = "hosting-disk-pct")]
    pub hosting_disk_pct: f64,
    /// Hard upper clamp in bytes for the aggregate disk budget (#4683, #6636).
    /// Default 5 GiB on a desktop peer, 32 GiB on a gateway or hosted server.
    /// Written only when chosen (`PRESENCE_CONFIG_FORMAT`); a released file's
    /// old 32 GiB default on a desktop peer reads as unset (`STALE_DEFAULTS`).
    #[serde(default = "default_max_hosting_disk", rename = "max-hosting-disk")]
    pub max_hosting_disk: u64,
    /// Deprecated no-op retained for 2 releases while `--hosting-mem-share` is
    /// retired (#6636). Ignored at runtime; resident hosting memory is sized
    /// automatically at 1/8 of the host/cgroup memory limit.
    #[serde(default = "default_hosting_mem_share", rename = "hosting-mem-share")]
    pub hosting_mem_share: f64,
    /// Per-user secret-storage quota in bytes for hosted mode (#4561, P5 of
    /// #4381). Bounds a single hosted user's TOTAL on-disk footprint (active
    /// secret-value blobs + the `.keys` enumeration registry) under their
    /// `users/<user_id>/` tree, summed across delegates. Per-user value
    /// snapshots are disabled, so there is no `.snapshots/` growth to charge.
    /// REJECT-on-full (never evict). Default 4 MiB; `0` disables. No effect
    /// outside hosted mode (local single-user secrets are never quota-checked).
    #[serde(
        default = "default_per_user_secret_quota_bytes",
        rename = "per-user-secret-quota"
    )]
    pub per_user_secret_quota_bytes: u64,
    /// Per-delegate quota in bytes for [`crate::wasm_runtime::SecretScope::Local`]
    /// secret storage: every file under the delegate's secrets directory except
    /// the hosted `users/` tree (value blobs, `.keys`, `.snapshots/`), each
    /// charged in 4 KiB units. Only growth past it is rejected; nothing is
    /// evicted. Default 64 MiB; `0` disables.
    #[serde(
        default = "default_local_delegate_secret_quota_bytes",
        rename = "local-delegate-secret-quota"
    )]
    pub local_delegate_secret_quota_bytes: u64,
    /// Inactivity TTL in seconds after which a HOSTED user's entire per-user
    /// data is reclaimed by a background sweep (#4561, P5 of #4381). Durable,
    /// real-calendar time (survives restarts). Default 2_592_000 (30 days);
    /// `0` disables the sweep. No effect outside hosted mode — Local
    /// single-user data is never enumerated or reclaimed.
    #[serde(
        default = "default_per_user_inactive_ttl_secs",
        rename = "per-user-inactive-ttl"
    )]
    pub per_user_inactive_ttl_secs: u64,
    /// How often (seconds) the inactive-user reclaim sweep runs (#4561). Only
    /// relevant in hosted mode with a non-zero TTL. Default 3_600 (hourly).
    #[serde(
        default = "default_inactive_user_sweep_interval_secs",
        rename = "inactive-user-sweep-interval"
    )]
    pub inactive_user_sweep_interval_secs: u64,
    /// Byte budget for the compiled-WASM **contract** module cache. The
    /// delegate cache gets a fraction of this
    /// (`DELEGATE_MODULE_CACHE_BUDGET_DIVISOR`), so the combined ceiling is
    /// ~1.25× this value. Bounds the cache by total compiled bytes rather than
    /// entry count, so a node hosting many contracts doesn't thrash (issue
    /// #4441). When unset, desktop peers (`!is_gateway && !hosted_mode`) cap
    /// effective RAM scaling at 512 MiB (yielding 64 MiB), while gateways and
    /// hosted-mode servers scale with full system/cgroup RAM
    /// (`clamp(total_ram / 8, 64 MiB, 4 GiB)`).
    #[serde(
        default = "default_module_cache_budget_bytes",
        rename = "module-cache-budget-bytes"
    )]
    pub module_cache_budget_bytes: usize,

    /// How the node bounds the compile of contract code (`off`, `dry-run`,
    /// `enforce`), as the operator chose it. `None` means no choice was made:
    /// the node runs [`CompileIsolationMode::default`] (see
    /// [`Config::compile_isolation_mode`]) and `config.toml` carries no key, so
    /// a later release's default applies to it. A release that does not know
    /// the key ignores it, and one that does but finds it missing uses its own
    /// default.
    #[serde(
        default,
        rename = "compile-isolation",
        skip_serializing_if = "Option::is_none"
    )]
    pub compile_isolation: Option<CompileIsolationMode>,

    /// The `config.toml` layout this file was written in. A file without the
    /// key was written by a release before it existed and reads as
    /// [`LEGACY_CONFIG_FORMAT`]; this release writes [`CONFIG_FORMAT`]. It
    /// tells a value a release wrote on the operator's behalf apart from one
    /// the operator chose: for every setting from [`PRESENCE_CONFIG_FORMAT`]
    /// on, and for `compile-isolation` (see [`file_compile_isolation`]) from
    /// format 2. An older release
    /// ignores the key and drops it when it rewrites the file, so after a
    /// rollback to such a release and an upgrade back the file reads as
    /// format 1 again: an `off` chosen in config.toml is then read as the old
    /// default (with a warning naming the file), while an `off` from the CLI
    /// flag or the environment is not affected.
    #[serde(default = "legacy_config_format", rename = "config-format")]
    pub config_format: u32,

    /// Whether to write the local append-only diagnostic event log
    /// (`_EVENT_LOG`). Resolved in [`ConfigArgs::build`], where the operation
    /// mode is known: defaults ON in `local` mode and OFF in `network` mode,
    /// with an explicit `--enable-event-log` / `FREENET_ENABLE_EVENT_LOG` /
    /// `enable-event-log` setting always winning.
    ///
    /// Deliberately `Option<bool>` rather than `bool`: a config.toml written by
    /// an older release has NO `enable-event-log` key, and a plain
    /// `#[serde(default)] bool` would deserialize that absence to `false`,
    /// indistinguishable from an operator's explicit `false`. The merge in
    /// [`ConfigArgs::build`] would then pin that `false` forever and silently
    /// strip the event log from upgrading `local`-mode nodes (breaking
    /// `fdev verify-state`) — the #3890/#4275 silent-revert class. Keeping the
    /// absence as `None` lets [`Config::event_log_enabled`] re-derive the
    /// mode-dependent default.
    ///
    /// NOT related to the telemetry that feeds telemetry.freenet.org; see the
    /// `ConfigArgs::enable_event_log` docs (#4968).
    #[serde(
        default,
        rename = "enable-event-log",
        skip_serializing_if = "Option::is_none"
    )]
    pub enable_event_log: Option<bool>,

    /// Telemetry configuration
    #[serde(flatten)]
    pub telemetry: TelemetryConfig,

    /// OpenTelemetry SDK metrics exporter settings. Strictly isolated from
    /// `telemetry` above — see `docs/design/otel-metrics-exporter.md`.
    #[serde(flatten)]
    pub otel: OtelConfig,

    /// Maximum seconds to wait on graceful shutdown for in-flight
    /// client-originated operations (PUT/UPDATE/GET/SUBSCRIBE) to
    /// finish before tearing down peer connections.
    ///
    /// Each op is waited for only until its own drain deadline: 60 s
    /// (`OPERATION_TTL`) after it was admitted, pushed out by streaming
    /// activity to whatever that phase's own liveness rule allows (240 s
    /// of silence for a streaming PUT attempt, a GET stream claim while it
    /// is pending, about 6 s between a GET stream's fragments) and to 60 s after a
    /// streaming phase ends. An op past that deadline is retrying,
    /// stalled, or waiting on a peer that never answered, and is not
    /// waited for (#5838). Client UPDATE and SUBSCRIBE ops have no
    /// streaming phase and get the 60 s window only. Every wait is still
    /// bounded by this setting.
    ///
    /// Set to `0` to disable the drain entirely (legacy behaviour:
    /// disconnect immediately on SIGTERM). Default is 30s, which
    /// covers a typical `freenet-git` mirror push (~3 MiB pack split
    /// into 4 chunks) plus headroom. systemd's `TimeoutStopSec` is
    /// 45s in the generated unit (30s drain + 15s peer-teardown
    /// headroom) — raise both in lockstep if you raise this value;
    /// `TimeoutStopSec` is the hard ceiling at which systemd
    /// SIGKILLs the process.
    ///
    /// Motivation: release-driven auto-update was killing in-flight
    /// `freenet-git` mirror PUTs on the nova gateway, producing
    /// repeated `Mirror to Freenet` failure alerts to
    /// `#freenet-dev:matrix.org`.
    #[serde(
        default = "default_shutdown_drain_secs",
        rename = "shutdown-drain-secs"
    )]
    pub shutdown_drain_secs: u64,

    /// Operator opt-out of the automatic self-update check. RUNTIME-ONLY, NOT
    /// persisted (`#[serde(skip)]`, like `secrets_dir` /
    /// `TelemetryConfig::is_test_environment`): it is set from the
    /// `--disable-auto-update` CLI flag in `build()`. Default `false`, so a
    /// release node auto-updates exactly as before. See the flag's rustdoc on
    /// `ConfigArgs::disable_auto_update` for why a from-source deployment
    /// (web.freenet.org) needs it (#4690).
    #[serde(skip)]
    pub disable_auto_update: bool,

    /// Set on the boot where a format-1 `compile-isolation = "off"` was read
    /// as the old default (see [`file_compile_isolation`]). Recorded, NOT
    /// logged: `build()` runs before the tracing subscriber is installed, so
    /// [`Config::log_config_file_notes`] reports it.
    #[serde(skip)]
    pub compile_isolation_legacy_off: bool,

    /// Set on the boot where a desktop peer's `max-hosting-disk` of 32 GiB,
    /// in a file below [`PRESENCE_CONFIG_FORMAT`], was read as the old
    /// default (`STALE_DEFAULTS`) and the cap it resolved to is lower (an
    /// explicit `max-hosting-storage` above the desktop default keeps the
    /// 32 GiB, so nothing changed to note). Recorded for
    /// [`Config::log_config_file_notes`], like the field above.
    #[serde(skip)]
    pub hosting_disk_legacy_default: bool,

    /// Set when config.toml did not parse with its default-valued settings
    /// removed, so they were read as set (#6675): the parse error. Recorded
    /// for [`Config::log_config_file_notes`], like the field above.
    #[serde(skip)]
    pub config_read_fallback: Option<String>,

    /// Why rewriting an existing config.toml failed on this boot, if it did:
    /// the node runs with the resolved config and the file is left as it was.
    /// Recorded for [`Config::log_config_file_notes`], like the field above.
    #[serde(skip)]
    pub persist_failed: Option<String>,
}

/// `quic-floor-gate-percent` as set: the value when it is a whole number
/// from 0 to 100, otherwise 0 (off), with a warning the first time `warned`
/// is unset.
fn floor_gate_percent_from(raw: &str, warned: &AtomicBool) -> u8 {
    match raw.trim().parse::<u8>() {
        Ok(percent) if percent <= 100 => percent,
        _ => {
            if first_warning(warned) {
                tracing::warn!(
                    value = raw,
                    "quic-floor-gate-percent is not a whole number from 0 to 100; FloorGate is off"
                );
            }
            0
        }
    }
}

/// True the first time it is called with `warned`, false after.
fn first_warning(warned: &AtomicBool) -> bool {
    !warned.swap(true, std::sync::atomic::Ordering::Relaxed)
}

/// Default graceful-shutdown drain window, in seconds. Public so the service
/// wrappers' orphan-reap grace can be tested against it (#5577).
pub const DEFAULT_SHUTDOWN_DRAIN_SECS: u64 = 30;

fn default_shutdown_drain_secs() -> u64 {
    DEFAULT_SHUTDOWN_DRAIN_SECS
}

/// Per-node resident memory profile.
///
/// A background desktop peer (`!is_gateway && !ws_api.hosted_mode`) shares a
/// workstation with browsers, editors, and other apps, so its resident caches
/// and executor pool should stay within a tight envelope even on a 32-64 GiB
/// machine. Gateways and hosted-mode nodes (`Server`) keep the full host/cgroup
/// RAM scaling.
///
/// Kept per-node on [`Config`] rather than in a process-global static so
/// multi-node simulations with mixed gateways and desktop peers stay isolated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MemoryProfile {
    /// Background peer on a user's machine: caps resident memory scaling at
    /// [`DESKTOP_MEMORY_LIMIT_BYTES`], QUIC memory scaling at
    /// [`DESKTOP_QUIC_MEMORY_LIMIT_BYTES`], and the default WASM executor pool
    /// at [`DESKTOP_MAX_RUNTIME_POOL_SIZE`].
    Desktop,
    /// Dedicated gateway or hosted-mode server: scales resident caches and
    /// executor pool from full host/cgroup RAM and core count.
    Server,
}

/// Resident memory scaling cap for a [`MemoryProfile::Desktop`] peer (512 MiB).
///
/// Caps the effective RAM input passed to resident cache budgets (compiled
/// module caches, redb page cache, Wasmtime store arenas, summary/delta caches,
/// interest delta cache, delegate park/context caches, and outbound transfer
/// budget) so a desktop peer on a high-RAM laptop stays polite in the
/// background. On hosts with less than 512 MiB of usable RAM, the smaller
/// host/cgroup limit still governs.
///
/// The hosting resident-overhead budget is deliberately NOT capped by this: it
/// bounds how many contracts the peer hosts for the network, not a reloadable
/// cache. See `ring::hosting::hosting_memory_limit`.
pub(crate) const DESKTOP_MEMORY_LIMIT_BYTES: usize = 512 * 1024 * 1024;

/// QUIC memory scaling cap for a [`MemoryProfile::Desktop`] peer (2 GiB).
///
/// Separate from [`DESKTOP_MEMORY_LIMIT_BYTES`] because `quic_connection_cap`
/// scales down below `DEFAULT_MAX_CONNECTIONS` (64) at 1 GiB (48) and 512 MiB,
/// whereas 2 GiB yields `quic_connection_cap = 80 >= 64` (preserving full peer
/// connectivity) while capping the lazy QUIC growth buffer budget at 128 MiB
/// instead of scaling unboundedly with host RAM (e.g. 3.75 GiB on a 60 GiB
/// laptop). On hosts with less than 2 GiB of usable RAM, the smaller
/// host/cgroup limit still governs.
pub(crate) const DESKTOP_QUIC_MEMORY_LIMIT_BYTES: usize = 2 * 1024 * 1024 * 1024;

/// Default upper bound on the WASM contract executor pool for a
/// [`MemoryProfile::Desktop`] peer (2 executors, plus the dedicated delegate
/// executor). Explicit `FREENET_RUNTIME_POOL_SIZE` overrides still apply up to
/// [`MAX_RUNTIME_POOL_SIZE`].
pub(crate) const DESKTOP_MAX_RUNTIME_POOL_SIZE: usize = 2;

/// Maximum number of Tokio async worker threads for a
/// [`MemoryProfile::Desktop`] peer (4 workers).
///
/// Desktop peers serve a single user's apps and at most 64 ring peers, so
/// spawning 16-32 Tokio workers on high-core laptops wastes thread stacks,
/// epoll wakeups, and cross-core work-stealing contention. Gateways and
/// hosted-mode servers keep full `available_parallelism()` scaling.
pub(crate) const DESKTOP_MAX_WORKER_THREADS: usize = 4;

/// Default upper bound on Tokio blocking-pool threads (`(cores * 2).clamp(4, 32)`).
///
/// Tokio spawns blocking threads lazily on demand, so retaining 32 slots of
/// burst headroom costs zero idle threads on quiet desktop peers while
/// avoiding blocking-pool saturation during concurrent zstd compression, WASM
/// execution, and disk reads.
pub(crate) const DEFAULT_MAX_BLOCKING_THREADS_CAP: usize = 32;

/// Fallback `max_blocking_threads` when `std::thread::available_parallelism`
/// fails.
const DEFAULT_MAX_BLOCKING_THREADS_FALLBACK: usize = 8;

/// Idle keep-alive for Tokio blocking and `block_in_place` replacement threads
/// (60 s, up from Tokio's 10 s default).
///
/// Prevents blocking and replacement worker threads from exiting and
/// respawning every 10 seconds across intermittent WASM execution and storage
/// operations.
pub(crate) const TOKIO_THREAD_KEEP_ALIVE: Duration = Duration::from_secs(60);

/// Sizing parameters for the node's main Tokio multi-threaded runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokioRuntimeSizing {
    pub worker_threads: usize,
    pub max_blocking_threads: usize,
    pub thread_keep_alive: Duration,
    pub is_desktop_profile: bool,
}

impl MemoryProfile {
    /// Derive the memory profile from the node's role flags.
    pub(crate) const fn from_roles(is_gateway: bool, hosted_mode: bool) -> Self {
        if is_gateway || hosted_mode {
            Self::Server
        } else {
            Self::Desktop
        }
    }

    /// Cap `host_ram` for resident cache and pool-arena sizing under this
    /// profile. Never raises a smaller host or cgroup limit.
    pub(crate) const fn effective_memory_limit(self, host_ram: usize) -> usize {
        match self {
            Self::Desktop => {
                if host_ram < DESKTOP_MEMORY_LIMIT_BYTES {
                    host_ram
                } else {
                    DESKTOP_MEMORY_LIMIT_BYTES
                }
            }
            Self::Server => host_ram,
        }
    }

    /// Cap `host_ram` for QUIC endpoint buffer and connection-cap sizing under
    /// this profile. Never raises a smaller host or cgroup limit.
    pub(crate) const fn effective_quic_memory_limit(self, host_ram: usize) -> usize {
        match self {
            Self::Desktop => {
                if host_ram < DESKTOP_QUIC_MEMORY_LIMIT_BYTES {
                    host_ram
                } else {
                    DESKTOP_QUIC_MEMORY_LIMIT_BYTES
                }
            }
            Self::Server => host_ram,
        }
    }

    /// Default upper bound on the contract executor pool size for this profile.
    pub(crate) const fn max_runtime_pool_size(self) -> usize {
        match self {
            Self::Desktop => DESKTOP_MAX_RUNTIME_POOL_SIZE,
            Self::Server => MAX_RUNTIME_POOL_SIZE,
        }
    }

    /// Compute Tokio runtime thread sizing for this profile given host logical
    /// core count (or `None` if `available_parallelism()` failed) and an
    /// optional explicit `max_blocking_threads` override.
    pub(crate) fn tokio_runtime_sizing(
        self,
        available_cores: Option<usize>,
        explicit_max_blocking_threads: Option<usize>,
    ) -> TokioRuntimeSizing {
        let cores = available_cores.unwrap_or(1).max(1);
        let worker_threads = match self {
            Self::Desktop => cores.min(DESKTOP_MAX_WORKER_THREADS),
            Self::Server => cores,
        };
        let max_blocking_threads = explicit_max_blocking_threads
            // Clamp to `1..=(usize::MAX - worker_threads)` so Tokio's
            // `max_blocking_threads > 0` check and `max_blocking_threads +
            // worker_threads` blocking-pool sizing can neither panic nor wrap.
            .map(|n| n.clamp(1, usize::MAX - worker_threads))
            .unwrap_or_else(|| default_max_blocking_threads_for_cores(available_cores));
        TokioRuntimeSizing {
            worker_threads,
            max_blocking_threads,
            thread_keep_alive: TOKIO_THREAD_KEEP_ALIVE,
            is_desktop_profile: matches!(self, Self::Desktop),
        }
    }
}

#[derive(Debug, Default)]
struct PersistedRuntimeHints {
    is_gateway: Option<bool>,
    hosted_mode: Option<bool>,
    max_blocking_threads: Option<usize>,
}

/// `dir`'s [`LOCAL_CONFIG_SUBDIR`] when the node runs in local mode and a
/// config file exists there (#6779), else `None`: the node then reads `dir`
/// itself. With no `mode` (bare `freenet`), the mode is the shared file's,
/// or local when only a local file exists and it does not name network mode.
/// Read-only, so the pre-runtime peek can use it too.
fn local_config_dir_with_file(dir: &Path, mode: Option<OperationMode>) -> Option<PathBuf> {
    // A machine that has only run `freenet local` has no shared file, and
    // only local mode writes under `local/`, so a config file there keeps a
    // bare `freenet` in local mode; `build()` then reads it and reports it if
    // it does not parse. A shared file that exists but names no readable mode
    // is not overridden: the node reads it (and reports a parse failure).
    let mode_from_files = mode.is_none();
    let local_dir = dir.join(LOCAL_CONFIG_SUBDIR);
    let has_local_file = local_dir.is_dir()
        && matches!(
            ConfigArgs::locate_config_file(&local_dir, false),
            Ok(Some(_))
        );
    let mode = mode.or_else(|| match ConfigArgs::locate_config_file(dir, false) {
        Ok(Some(_)) => peek_persisted_mode(dir),
        Ok(None) => has_local_file.then_some(OperationMode::Local),
        Err(_) => None,
    });
    if mode != Some(OperationMode::Local) || !has_local_file {
        return None;
    }
    // With no mode on the command line, `build()` takes the mode from the
    // file it reads. A local file hand-edited to `mode = "network"` would
    // then run network mode and write its settings into the shared file
    // (#6779), so it is not read, whatever the shared file says.
    if mode_from_files && peek_persisted_mode(&local_dir) == Some(OperationMode::Network) {
        return None;
    }
    Some(local_dir)
}

/// Whether `a` was modified after `b`. False when either is missing.
fn newer_than(a: &Path, b: &Path) -> bool {
    let modified = |p: &Path| std::fs::metadata(p).and_then(|m| m.modified()).ok();
    matches!((modified(a), modified(b)), (Some(a), Some(b)) if a > b)
}

/// Whether the config file in `dir` sets `telemetry-enabled = false`.
fn peek_telemetry_opt_out(dir: &Path) -> bool {
    let Ok(Some((path, ext))) = ConfigArgs::locate_config_file(dir, false) else {
        return false;
    };
    let Ok(text) = std::fs::read_to_string(path) else {
        return false;
    };
    // The only spelling the parser accepts (`TelemetryConfig::enabled`).
    let key = "telemetry-enabled";
    match ext {
        "toml" => toml::from_str::<toml::Table>(&text)
            .is_ok_and(|t| t.get(key).and_then(|v| v.as_bool()) == Some(false)),
        "json" => serde_json::from_str::<serde_json::Value>(&text)
            .is_ok_and(|v| v.get(key).and_then(|v| v.as_bool()) == Some(false)),
        _ => false,
    }
}

/// Read-only peek of the `mode` a config file in `dir` records.
fn peek_persisted_mode(dir: &Path) -> Option<OperationMode> {
    let (path, ext) = ConfigArgs::locate_config_file(dir, false).ok()??;
    let text = std::fs::read_to_string(path).ok()?;
    match ext {
        "toml" => toml::from_str::<toml::Table>(&text)
            .ok()?
            .get("mode")?
            .clone()
            .try_into()
            .ok(),
        "json" => serde_json::from_str::<serde_json::Value>(&text)
            .ok()?
            .get("mode")
            .and_then(|v| serde_json::from_value(v.clone()).ok()),
        _ => None,
    }
}

/// Read-only peek of persisted runtime hints (`is_gateway`, `hosted-mode`, and
/// `max_blocking_threads`) from the config file selected by
/// [`ConfigArgs::locate_config_file`], using small stack space so it can run on
/// the process main thread before the Tokio runtime is built (see
/// `tests/main_thread_stack.rs`). Never creates, modifies, or deletes any file
/// or directory.
fn peek_persisted_runtime_hints(dir: &Path) -> PersistedRuntimeHints {
    fn spellings_for(key: &str) -> &'static [&'static str] {
        CONFIG_KEY_SPELLINGS
            .iter()
            .copied()
            .find(|group| group.contains(&key))
            .expect("runtime hint key must be listed in CONFIG_KEY_SPELLINGS")
    }

    let Ok(Some((path, ext))) = ConfigArgs::locate_config_file(dir, false) else {
        return PersistedRuntimeHints::default();
    };
    let Ok(text) = std::fs::read_to_string(&path) else {
        return PersistedRuntimeHints::default();
    };

    match ext {
        "toml" => {
            let Ok(table) = toml::from_str::<toml::Table>(&text) else {
                return PersistedRuntimeHints::default();
            };
            // Follow `CONFIG_KEY_SPELLINGS` winner order so peek matches `read_config_with_meta`.
            let is_gateway = spellings_for("is_gateway")
                .iter()
                .find_map(|k| table.get(*k))
                .and_then(|v| v.as_bool());
            let hosted_mode = table.get("hosted-mode").and_then(|v| v.as_bool());
            let max_blocking_threads = spellings_for("max_blocking_threads")
                .iter()
                .find_map(|k| table.get(*k))
                .and_then(|v| v.as_integer())
                .and_then(|n| usize::try_from(n).ok());
            PersistedRuntimeHints {
                is_gateway,
                hosted_mode,
                max_blocking_threads,
            }
        }
        "json" => {
            let Ok(serde_json::Value::Object(map)) =
                serde_json::from_str::<serde_json::Value>(&text)
            else {
                return PersistedRuntimeHints::default();
            };
            // Follow `CONFIG_KEY_SPELLINGS` winner order and match `read_config_with_meta`
            // JSON null stripping (#5124): a `null` primary spelling must not shadow
            // a non-null alias.
            let is_gateway = spellings_for("is_gateway")
                .iter()
                .find_map(|k| map.get(*k).filter(|v| !v.is_null()))
                .and_then(|v| v.as_bool());
            let hosted_mode = map
                .get("hosted-mode")
                .filter(|v| !v.is_null())
                .and_then(|v| v.as_bool());
            let max_blocking_threads = spellings_for("max_blocking_threads")
                .iter()
                .find_map(|k| map.get(*k).filter(|v| !v.is_null()))
                .and_then(|v| v.as_u64())
                .and_then(|n| usize::try_from(n).ok());
            PersistedRuntimeHints {
                is_gateway,
                hosted_mode,
                max_blocking_threads,
            }
        }
        _ => PersistedRuntimeHints::default(),
    }
}

impl ConfigArgs {
    /// Resolve Tokio runtime thread sizing before building the runtime.
    ///
    /// Performs a lightweight, read-only peek of the config file when needed
    /// so gateways, hosted-mode nodes, and explicit `max_blocking_threads`
    /// settings configured via file are honored, while desktop peers cap
    /// async workers at `DESKTOP_MAX_WORKER_THREADS` (4).
    pub fn tokio_runtime_sizing(&self) -> TokioRuntimeSizing {
        let cores = std::thread::available_parallelism().map(usize::from).ok();
        self.tokio_runtime_sizing_for_cores(cores)
    }

    fn tokio_runtime_sizing_for_cores(&self, available_cores: Option<usize>) -> TokioRuntimeSizing {
        let mut is_gateway = self.network_api.is_gateway;
        let mut hosted_mode = self.ws_api.hosted_mode;
        let mut max_blocking_threads = self.max_blocking_threads;

        let needs_role_peek = !is_gateway && hosted_mode != Some(true);
        let needs_blocking_peek = max_blocking_threads.is_none();
        if needs_role_peek || needs_blocking_peek {
            let peek_dir = if let Some(dir) = self.config_paths.config_dir.as_ref() {
                Some(dir.clone())
            } else if !cfg!(any(test, debug_assertions)) && self.id.is_none() {
                ProjectDirs::from(QUALIFIER, ORGANIZATION, APPLICATION)
                    .map(|d| d.config_local_dir().to_path_buf())
            } else {
                None
            };
            if let Some(dir) = peek_dir {
                // The file `build()` will read for this mode (#6779).
                let dir = local_config_dir_with_file(&dir, self.mode).unwrap_or(dir);
                let hints = peek_persisted_runtime_hints(&dir);
                if hints.is_gateway == Some(true) {
                    is_gateway = true;
                }
                if hosted_mode.is_none() {
                    hosted_mode = hints.hosted_mode;
                }
                if max_blocking_threads.is_none() {
                    max_blocking_threads = hints.max_blocking_threads;
                }
            }
        }

        let profile = MemoryProfile::from_roles(is_gateway, hosted_mode.unwrap_or(false));
        profile.tokio_runtime_sizing(available_cores, max_blocking_threads)
    }
}

/// Resolve the runtime executor pool size for a [`MemoryProfile::Server`] node
/// (and fallback callers without a `Config`).
///
/// Prefer [`Config::runtime_pool_size`] whenever a `Config` is available so
/// desktop peers receive the [`DESKTOP_MAX_RUNTIME_POOL_SIZE`] cap.
pub(crate) fn runtime_pool_size() -> NonZeroUsize {
    runtime_pool_size_for_profile(MemoryProfile::Server)
}

/// Resolve the runtime executor pool size for `profile`: reserve one logical
/// core for the Tokio event loop and OS scheduling (`available_parallelism() - 1`),
/// clamped to `[1, profile.max_runtime_pool_size()]` (2 on desktop peers, 16 on
/// gateways/hosted servers to stay well within [`default_max_blocking_threads`]).
/// `FREENET_RUNTIME_POOL_SIZE` still overrides up to [`MAX_RUNTIME_POOL_SIZE`]
/// for tests and benchmarks.
pub(crate) fn runtime_pool_size_for_profile(profile: MemoryProfile) -> NonZeroUsize {
    let cores = std::thread::available_parallelism().map(|n| n.get()).ok();
    let override_value = std::env::var(RUNTIME_POOL_SIZE_ENV)
        .ok()
        .and_then(|s| s.parse::<usize>().ok());
    resolve_pool_size_for_profile(cores, override_value, profile)
}

/// Env var overriding [`runtime_pool_size`] (useful for tests).
const RUNTIME_POOL_SIZE_ENV: &str = "FREENET_RUNTIME_POOL_SIZE";

/// Upper bound on the executor pool, keeping it well within
/// [`default_max_blocking_threads`].
const MAX_RUNTIME_POOL_SIZE: usize = 16;

/// Pure clamp math behind [`runtime_pool_size`], split out so its boundaries are
/// unit-testable without mutating the process-global environment (which would
/// race every other test in the binary) or depending on the test host's core
/// count.
///
/// `cores` is `None` when the OS cannot report parallelism; `override_value` is
/// the parsed env var when set.
#[cfg(test)]
fn resolve_pool_size(cores: Option<usize>, override_value: Option<usize>) -> NonZeroUsize {
    resolve_pool_size_for_profile(cores, override_value, MemoryProfile::Server)
}

/// Profile-aware pure clamp math behind [`runtime_pool_size_for_profile`].
fn resolve_pool_size_for_profile(
    cores: Option<usize>,
    override_value: Option<usize>,
    profile: MemoryProfile,
) -> NonZeroUsize {
    let from_cores = cores
        .unwrap_or(4)
        .saturating_sub(1)
        .clamp(1, profile.max_runtime_pool_size());
    let resolved = override_value
        .map(|n| n.clamp(1, MAX_RUNTIME_POOL_SIZE))
        .unwrap_or(from_cores);
    NonZeroUsize::new(resolved).expect("clamped to at least 1")
}

/// Default max blocking threads: 2x CPU cores, clamped to 4-32.
fn default_max_blocking_threads_for_cores(available_cores: Option<usize>) -> usize {
    available_cores
        .map(|n| {
            n.saturating_mul(2)
                .clamp(4, DEFAULT_MAX_BLOCKING_THREADS_CAP)
        })
        .unwrap_or(DEFAULT_MAX_BLOCKING_THREADS_FALLBACK)
}

/// Default max blocking threads: 2x CPU cores, clamped to 4-32.
fn default_max_blocking_threads() -> usize {
    default_max_blocking_threads_for_cores(
        std::thread::available_parallelism().map(usize::from).ok(),
    )
}

/// Serde fallback for a `config.toml` with no `max-hosting-storage` key.
///
/// Resolves to [`crate::ring::default_hosting_budget_bytes`] (32 GiB). The file
/// merge in `ConfigArgs::build` takes the key only when it is a choice (see
/// `storage_is_default` there), and with no explicit `--max-hosting-storage`
/// the state cap defaults to the node's resolved `max_hosting_disk`.
fn default_max_hosting_storage() -> u64 {
    crate::ring::default_hosting_budget_bytes()
}

/// Default fraction of Freenet-reachable disk capacity for the aggregate disk
/// budget (#4683): resolves to [`crate::ring::DEFAULT_HOSTING_DISK_PCT`] (0.5),
/// the single source of truth shared with the sizing math.
fn default_hosting_disk_pct() -> f64 {
    crate::ring::DEFAULT_HOSTING_DISK_PCT
}

/// Serde fallback for a `config.toml` with no `max-hosting-disk` key: the
/// 32 GiB default of every release through 0.2.174
/// ([`crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES`]). It is not this
/// node's default on a desktop peer: `ConfigArgs::build` merges the key only
/// when the file sets it, and [`resolved_defaults`] names the per-profile
/// default.
fn default_max_hosting_disk() -> u64 {
    crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES
}

/// Default fraction of the node's memory limit that hosted contracts may hold
/// in RAM (#5647): resolves to
/// [`crate::ring::DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE`] (0.125), the single
/// source of truth shared with the sizing math.
fn default_hosting_mem_share() -> f64 {
    crate::ring::DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE
}

/// Default per-user secret-storage quota (4 MiB). Resolves to
/// [`crate::wasm_runtime::DEFAULT_PER_USER_SECRET_QUOTA_BYTES`], the single
/// source of truth for the in-code default, so the operator-facing default and
/// the store's fallback never drift apart.
fn default_per_user_secret_quota_bytes() -> u64 {
    crate::wasm_runtime::DEFAULT_PER_USER_SECRET_QUOTA_BYTES as u64
}

/// Default per-delegate Local secret quota (64 MiB), from
/// [`crate::wasm_runtime::DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES`].
fn default_local_delegate_secret_quota_bytes() -> u64 {
    crate::wasm_runtime::DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES
}

/// Default inactive-user TTL (30 days). Resolves to
/// [`crate::wasm_runtime::DEFAULT_PER_USER_INACTIVE_TTL_SECS`], the single
/// source of truth, so the operator-facing default and the sweep's fallback
/// never drift.
const fn default_per_user_inactive_ttl_secs() -> u64 {
    crate::wasm_runtime::DEFAULT_PER_USER_INACTIVE_TTL_SECS
}

/// Default inactive-user sweep interval (1 hour). Far finer than the 30-day
/// TTL, so reclamation lag is negligible while the periodic disk walk stays
/// cheap.
const fn default_inactive_user_sweep_interval_secs() -> u64 {
    3_600
}

/// Default contract-module cache byte budget, scaled to system RAM
/// (`clamp(total_ram / 8, 64 MiB, 4 GiB)`).
///
/// Resolves to [`crate::wasm_runtime::default_module_cache_budget_bytes`], the
/// single source of truth, so the operator-facing default and the in-code
/// default never drift.
fn default_module_cache_budget_bytes() -> usize {
    crate::wasm_runtime::default_module_cache_budget_bytes()
}

/// The `config.toml` layout a file without a `config-format` key was written
/// in: every release before the key existed.
pub const LEGACY_CONFIG_FORMAT: u32 = 1;

/// The `config.toml` layout this release writes.
///
/// - Format 2 (never released): `compile-isolation` is written only when the
///   operator chose a mode.
/// - Format 3 ([`PRESENCE_CONFIG_FORMAT`]): every setting is written only when
///   it was chosen (#6675).
///
/// Bump it when a release stops writing a key whose value was only the
/// default, and key the migration for that key on the exact format that wrote
/// it (as [`file_compile_isolation`] does for format 1), never on "older than
/// `CONFIG_FORMAT`", so a later bump does not reinterpret files that already
/// distinguish a choice from a default.
pub const CONFIG_FORMAT: u32 = 3;

const fn legacy_config_format() -> u32 {
    LEGACY_CONFIG_FORMAT
}

/// The `compile-isolation` mode a config.toml of format `file_format`
/// contributes to a release writing `current_format`, and whether a saved
/// `off` was read as unset.
///
/// Every release before config format 2 wrote `compile-isolation` whether or
/// not the operator chose it, and its default was `off`. An `off` in a format-1
/// file is therefore the old default rather than a choice, and reads as unset,
/// so the node takes today's default. `ConfigArgs::build` then rewrites the file
/// in the current format without the key, so an `off` set after that is kept.
/// `dry-run` and `enforce` were never defaults and are kept from any format.
///
/// The rule matches format 1 exactly, never "older than the current format":
/// a later format bump must not turn a format-2 `off`, which was a choice,
/// back into the default.
///
/// Known gap: a release from before format 2 ignores `config-format` and drops
/// it when it rewrites the file, and writes `compile-isolation = "off"` itself.
/// After a rollback to such a release and an upgrade back, an `off` chosen in
/// config.toml reads as the old default again (with the note
/// [`Config::log_config_file_notes`] logs). An `off` from the CLI flag or the
/// environment is not affected.
fn file_compile_isolation(
    saved: Option<CompileIsolationMode>,
    file_format: u32,
    current_format: u32,
) -> (Option<CompileIsolationMode>, bool) {
    match saved {
        Some(CompileIsolationMode::Off)
            if file_format == LEGACY_CONFIG_FORMAT && file_format < current_format =>
        {
            (None, true)
        }
        other => (other, false),
    }
}

/// The first `config.toml` format in which a setting's presence means the
/// operator chose it (#6675).
///
/// Before it, `ConfigArgs::build` wrote every setting, defaults included, and
/// a written default read back as a choice on every later start, so a release
/// that changed the default never reached the node. From this format the node
/// writes a setting only when it was chosen (set in the file, or from the
/// command line or the environment with a value other than the default) or
/// when the file does not parse without it. A missing setting takes the
/// default of whichever release reads the file, so a crash-loop rollback to an
/// older release runs that release's defaults, not this one's.
///
/// The node also writes what it derived for itself and must keep: the data
/// and secrets paths, and the network port it picked at random on the first
/// start (`config::tests::WRITTEN_WITHOUT_A_CHOICE` lists them).
///
/// A file below this format, which includes one an older release rewrote after
/// a rollback (it drops `config-format`), is read by the rules in
/// [`config_file_unset_keys`] and rewritten in this format. Those rules cannot
/// tell a choice equal to today's default from a written default, so such a
/// choice is dropped: on the upgrade from a released file, and again after
/// each rollback to a release before this format and upgrade back.
pub const PRESENCE_CONFIG_FORMAT: u32 = 3;

/// The roles and file format the rules in [`config_file_unset_keys`] depend
/// on.
#[derive(Clone, Copy, Debug)]
struct ConfigFileContext {
    /// The `config-format` of the file being read, or [`CONFIG_FORMAT`] when
    /// classifying what this release writes.
    format: u32,
    /// The profile the node runs under now: the file's roles, overridden by
    /// the command line.
    effective_profile: MemoryProfile,
    /// Whether the node runs as a gateway now.
    effective_is_gateway: bool,
}

/// A value earlier releases wrote into `config.toml` as their default, which
/// is no longer the default and so must read as unset rather than as a choice.
///
/// Key each entry on the exact file format (and role, if the old default
/// depended on it) that wrote it: an entry that also matched files written
/// after the default changed would discard a choice.
struct StaleDefault {
    /// The key as this release writes it.
    key: &'static str,
    /// Whether `value`, read from the file `table` with context `ctx`, is that
    /// old default. `table` is there for a default that depended on another
    /// setting.
    matches: fn(value: &toml::Value, table: &toml::Table, ctx: &ConfigFileContext) -> bool,
}

/// Every [`StaleDefault`]. A release that changes a default which a release
/// before [`PRESENCE_CONFIG_FORMAT`] wrote adds an entry here, keyed on
/// `ctx.format < PRESENCE_CONFIG_FORMAT`; a default changed later needs none,
/// because no file of a later format holds it unless someone chose it.
const STALE_DEFAULTS: &[StaleDefault] = &[
    StaleDefault {
        // Every release before `PRESENCE_CONFIG_FORMAT` wrote
        // `telemetry-enabled = true`, chosen or not. Keep those files from
        // reading as an opt-in now that the default is off (#6516), unless
        // `telemetry-prompted = true` proves the user explicitly opted in
        // (e.g. via the installer during an upgrade from <=0.2.174).
        key: TELEMETRY_ENABLED_KEY,
        matches: |value, table, ctx| {
            ctx.format < PRESENCE_CONFIG_FORMAT
                && value.as_bool() == Some(true)
                && table
                    .get(TELEMETRY_PROMPTED_KEY)
                    .and_then(toml::Value::as_bool)
                    != Some(true)
        },
    },
    StaleDefault {
        // Releases before `PRESENCE_CONFIG_FORMAT` wrote the plain-HTTP
        // telemetry endpoint (`http://telemetry.freenet.org:4318`, or earlier
        // `http://nova.locut.us:4318`) into every file. Treat both as unset
        // so upgrades straight from <=0.2.174 move to HTTPS, while an explicit
        // plain-HTTP endpoint in a format-3+ file is kept (#6516).
        key: "telemetry-endpoint",
        matches: |value, _table, ctx| {
            ctx.format < PRESENCE_CONFIG_FORMAT
                && matches!(
                    value.as_str(),
                    Some(LEGACY_HTTP_TELEMETRY_ENDPOINT | LEGACY_TELEMETRY_ENDPOINT)
                )
        },
    },
    StaleDefault {
        // See `file_compile_isolation`.
        key: "compile-isolation",
        matches: |value, _table, ctx| {
            value.as_str() == Some("off")
                && file_compile_isolation(
                    Some(CompileIsolationMode::Off),
                    ctx.format,
                    CONFIG_FORMAT,
                )
                .1
        },
    },
    StaleDefault {
        // Every release before `PRESENCE_CONFIG_FORMAT` wrote the 32 GiB
        // default into every file; a desktop peer's default is now 5 GiB.
        // Gateways and hosted servers keep 32 GiB, which `resolved_defaults`
        // already reads as their default.
        key: "max-hosting-disk",
        matches: |value, _table, ctx| {
            ctx.format < PRESENCE_CONFIG_FORMAT
                && ctx.effective_profile == MemoryProfile::Desktop
                && value.as_integer()
                    == i64::try_from(crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES).ok()
        },
    },
];

/// The keys a `config.toml` table reads as unset, so the node takes the
/// current default for them (#6675).
pub(crate) struct UnsetKeys {
    /// Every such key, spelled as in the file.
    keys: Vec<String>,
    /// The subset matched by a [`StaleDefault`] entry: the value the node now
    /// runs with differs from the one in the file.
    stale: Vec<String>,
}

impl UnsetKeys {
    fn none() -> Self {
        Self {
            keys: Vec::new(),
            stale: Vec::new(),
        }
    }
}

/// What reading `config.toml` learned beyond the values it holds.
#[derive(Debug, Default)]
struct ConfigFileMeta {
    /// The settings the file sets, keyed in the spelling the node writes,
    /// leaving out the ones read as unset. A setting is written back as the
    /// operator's choice only while the node still runs with this value
    /// ([`render_config_toml`]).
    values: toml::Table,
    /// Whether the file is below [`PRESENCE_CONFIG_FORMAT`], so it holds
    /// defaults written by a release, not only choices.
    legacy: bool,
    /// The keys read as unset because they held a [`StaleDefault`], in the
    /// spelling the node writes.
    stale: Vec<String>,
    /// Why the file was read with fewer settings unset than the rules ask
    /// (see `read_config_with_meta`), if it was.
    read_fallback: Option<String>,
}

impl ConfigFileMeta {
    fn from_table(table: &toml::Table, legacy: bool, unset: UnsetKeys) -> Self {
        Self {
            values: table
                .iter()
                .filter(|(k, _)| *k != CONFIG_FORMAT_KEY)
                .map(|(k, v)| (canonical_config_key(k).to_string(), v.clone()))
                .collect(),
            legacy,
            stale: unset.stale,
            read_fallback: None,
        }
    }
}

/// The node roles the command line sets, which decide some defaults
/// ([`resolved_defaults`]).
#[derive(Clone, Copy, Debug, Default)]
struct CliRoles {
    is_gateway: bool,
    hosted_mode: Option<bool>,
}

impl CliRoles {
    /// The context for reading `table`, with the roles resolved the way the
    /// merge in `ConfigArgs::build` resolves them: the file can turn the
    /// gateway role on but not off, and a `hosted-mode` from the command line
    /// wins.
    fn context_for(self, table: &toml::Table) -> ConfigFileContext {
        let format = table
            .get(CONFIG_FORMAT_KEY)
            .and_then(toml::Value::as_integer)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(LEGACY_CONFIG_FORMAT);
        let file_gateway = config_key_spellings("is_gateway")
            .iter()
            .any(|k| table.get(*k).and_then(toml::Value::as_bool) == Some(true));
        let file_hosted = table
            .get("hosted-mode")
            .and_then(toml::Value::as_bool)
            .unwrap_or(false);
        let is_gateway = self.is_gateway || file_gateway;
        let hosted_mode = self.hosted_mode.unwrap_or(file_hosted);
        ConfigFileContext {
            format,
            effective_profile: MemoryProfile::from_roles(is_gateway, hosted_mode),
            effective_is_gateway: is_gateway,
        }
    }
}

/// Which keys of `table` read as unset.
///
/// - A key matching a [`StaleDefault`] entry: an old default.
/// - In a file below [`PRESENCE_CONFIG_FORMAT`], which holds every setting
///   whether chosen or not: a key whose value is the default this release
///   would choose, as [`value_is_default`] decides. Its value is unchanged by
///   reading it as unset, so this changes nothing on the start that does it;
///   it keeps the key out of the rewritten file, so a later default change
///   reaches it. A value an operator set to exactly today's default is read
///   the same way: the node keeps running with it until the default changes.
/// - From [`PRESENCE_CONFIG_FORMAT`] on, no other key: presence is a choice.
///
/// A key without which the file does not parse (a required field) is never
/// unset.
fn config_file_unset_keys(table: &toml::Table, ctx: &ConfigFileContext) -> UnsetKeys {
    let mut unset = UnsetKeys {
        keys: Vec::new(),
        stale: Vec::new(),
    };
    for (key, value) in table {
        if key == CONFIG_FORMAT_KEY {
            continue;
        }
        let canonical = canonical_config_key(key);
        if STALE_DEFAULTS
            .iter()
            .any(|stale| stale.key == canonical && (stale.matches)(value, table, ctx))
        {
            unset.keys.push(key.clone());
            unset.stale.push(canonical.to_string());
            continue;
        }
        if ctx.format >= PRESENCE_CONFIG_FORMAT {
            continue;
        }
        let default = serde_default(table, key);
        if default.is_some() && value_is_default(table, key, value, ctx, &default) {
            unset.keys.push(key.clone());
        }
    }
    unset
}

/// Whether `value`, held by `key` in the config table `table`, is the default
/// this release would resolve for it.
///
/// For most keys that is the serde default (what [`Config`] deserializes when
/// the key is absent). For a key whose default depends on the node's role or
/// on another setting, [`resolved_defaults`] lists the values instead.
fn value_is_default(
    table: &toml::Table,
    key: &str,
    value: &toml::Value,
    ctx: &ConfigFileContext,
    serde_default: &Option<Option<toml::Value>>,
) -> bool {
    match resolved_defaults(canonical_config_key(key), table, ctx) {
        Some(defaults) => defaults.contains(value),
        None => serde_default.as_ref() == Some(&Some(value.clone())),
    }
}

/// The defaults `ConfigArgs::build` resolves for a key whose default is not
/// its serde default, or `None` for every other key.
///
/// Each entry must agree with what `build` does when the key is absent from
/// `config.toml`. `config::tests::a_fresh_node_writes_only_required_and_derived_settings`
/// fails for a key whose default is neither its serde default nor listed
/// here, because the node then writes it.
fn resolved_defaults(
    key: &str,
    table: &toml::Table,
    ctx: &ConfigFileContext,
) -> Option<Vec<toml::Value>> {
    let int = |v: u64| toml::Value::Integer(i64::try_from(v).unwrap_or(i64::MAX));
    match key {
        // Its serde default is a free port picked at random, so comparing a
        // saved port against it is a lottery: a match would drop the port and
        // the node would come back on another one. A saved port is always kept.
        "network-port" => Some(Vec::new()),
        "max-number-of-connections" => {
            let min_connections = table
                .get("min-number-of-connections")
                .and_then(toml::Value::as_integer)
                .and_then(|v| usize::try_from(v).ok())
                .unwrap_or(DEFAULT_MIN_CONNECTIONS);
            let role_default = if ctx.effective_is_gateway {
                DEFAULT_GATEWAY_MAX_CONNECTIONS
            } else {
                DEFAULT_MAX_CONNECTIONS
            };
            Some(vec![int(role_default.max(min_connections) as u64)])
        }
        "module-cache-budget-bytes" => Some(vec![int(
            crate::wasm_runtime::default_module_cache_budget_bytes_for_profile(
                ctx.effective_profile,
            ) as u64,
        )]),
        // In a file below `PRESENCE_CONFIG_FORMAT` on a desktop peer, no
        // value is a default: those releases wrote only the old 32 GiB
        // (`STALE_DEFAULTS`), so any other value, the 5 GiB desktop default
        // included, was chosen. Reading a chosen 5 GiB as unset would drop it
        // from the rewrite, and a rollback would then run 32 GiB.
        "max-hosting-disk"
            if ctx.format < PRESENCE_CONFIG_FORMAT
                && ctx.effective_profile == MemoryProfile::Desktop =>
        {
            Some(Vec::new())
        }
        // In a file below `PRESENCE_CONFIG_FORMAT`, `true` is the written
        // default (`STALE_DEFAULTS`) and `false` was always chosen, so no
        // value is a default. Without this a legacy `false` would read as
        // unset once the default is off, and a rollback to a release whose
        // default is on would then turn telemetry back on.
        "telemetry-enabled" if ctx.format < PRESENCE_CONFIG_FORMAT => Some(Vec::new()),
        "max-hosting-disk" => Some(vec![int(
            crate::ring::default_max_hosting_disk_bytes_for_profile(ctx.effective_profile),
        )]),
        // `build` defaults `max-hosting-storage` to `max-hosting-disk`, so the
        // disk cap is the state cap's only default. Releases before this one
        // wrote this key at 32 GiB only when chosen (see the merge in `build`),
        // so 32 GiB is not a default in itself. On a desktop peer a legacy
        // file's 32 GiB disk cap is read as unset, so a state cap matching it
        // is a choice too. On a gateway or hosted server an absent disk key is
        // that profile's own 32 GiB default.
        "max-hosting-storage" => {
            let desktop = ctx.effective_profile == MemoryProfile::Desktop;
            let mut defaults = Vec::new();
            match table.get("max-hosting-disk") {
                Some(disk) => {
                    let stale_disk = desktop
                        && ctx.format < PRESENCE_CONFIG_FORMAT
                        && *disk == int(crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES);
                    if !stale_disk {
                        defaults.push(disk.clone());
                    }
                }
                None if !desktop => defaults.push(int(
                    crate::ring::default_max_hosting_disk_bytes_for_profile(ctx.effective_profile),
                )),
                None => {}
            }
            Some(defaults)
        }
        _ => None,
    }
}

/// The value [`Config`] deserializes for `key` when `table` does not hold it:
/// `Some(Some(value))`, `Some(None)` when that default is not written
/// (`skip_serializing_if`), or `None` when the table does not parse without
/// the key (a required field).
fn serde_default(table: &toml::Table, key: &str) -> Option<Option<toml::Value>> {
    let canonical = canonical_config_key(key);
    let mut without = table.clone();
    for spelling in config_key_spellings(canonical) {
        without.remove(spelling);
    }
    let config: Config = toml::Value::Table(without).try_into().ok()?;
    let written = toml::Value::try_from(&config).ok()?;
    Some(written.get(canonical).cloned())
}

/// The spelling the node writes for `key`, per [`CONFIG_KEY_SPELLINGS`].
fn canonical_config_key(key: &str) -> &str {
    CONFIG_KEY_SPELLINGS
        .iter()
        .find(|group| group.contains(&key))
        .map_or(key, |group| group[0])
}

/// Every spelling accepted for the key the node writes as `canonical`.
fn config_key_spellings(canonical: &str) -> Vec<&str> {
    CONFIG_KEY_SPELLINGS
        .iter()
        .find(|group| group[0] == canonical)
        .map_or_else(|| vec![canonical], |group| group.to_vec())
}

/// The `config-format` key.
const CONFIG_FORMAT_KEY: &str = "config-format";

/// `config.toml` as `ConfigArgs::build` writes it (format
/// [`PRESENCE_CONFIG_FORMAT`]): the settings of `config` that were chosen, and
/// the ones without which the file does not parse.
///
/// `file_values` holds the settings the file set (keyed in the spelling the
/// node writes), leaving out the ones it read as unset. One the node still
/// runs with is kept whatever its value. One the merge in `build` replaced (a
/// flag, or a migration re-deriving an old default) is judged like any other
/// setting: written only when its value is not the default. That keeps a
/// value from the command line or the environment on later starts without the
/// flag, as before (#4275), keeps derived values such as the data paths and
/// the network port, and never writes back a default a migration resolved.
fn render_config_toml(config: &Config, file_values: &toml::Table) -> std::io::Result<String> {
    let invalid = |e: &dyn std::fmt::Display| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
    };
    let full: toml::Table = match toml::Table::try_from(config) {
        Ok(full) => full,
        // A value TOML's integers cannot hold (above `i64::MAX`, such as the
        // `usize::MAX` streaming threshold simulations set) has no table form.
        // Write the whole config as releases before format 3 did; no file
        // holding such a value can be read back anyway.
        // It is labelled as a file below `PRESENCE_CONFIG_FORMAT`, which is
        // what it is: every setting, defaults included. Format 2, not 1: from
        // format 2 `compile-isolation` is written only when chosen, as here,
        // so a chosen `off` is not read as the format-1 default. Every hosting
        // cap is written here too, so on reload a `max-hosting-storage` equal to
        // the disk cap reads as the default, except on a desktop peer whose disk
        // cap is the old 32 GiB, which a file below format 3 reads as unset.
        Err(_) => {
            let mut legacy = config.clone();
            legacy.config_format = PRESENCE_CONFIG_FORMAT - 1;
            return toml::to_string(&legacy).map_err(|e| invalid(&e));
        }
    };
    let ctx = ConfigFileContext {
        format: CONFIG_FORMAT,
        effective_profile: config.memory_profile(),
        effective_is_gateway: config.is_gateway,
    };
    let mut written = toml::Table::new();
    for (key, value) in &full {
        if key == CONFIG_FORMAT_KEY || file_values.get(key) == Some(value) {
            written.insert(key.clone(), value.clone());
            continue;
        }
        // Always write `telemetry-enabled` in the opt-in flip release (#6516).
        // If this release crash-loops and rolls back to a prior binary whose
        // default is `true`, an omitted key would silently re-enable telemetry.
        // Safe to revert to presence-only once the previous release that
        // rollback can restore also defaults `telemetry-enabled` to `false`
        // (i.e. one release after 0.2.178).
        // When a value was already stored, a one-off `--telemetry-enabled`
        // must never erase a saved opt-out, whereas `--telemetry-enabled=false`
        // saves off over a saved on.
        if key == TELEMETRY_ENABLED_KEY {
            let to_write = match (
                file_values.get(key).and_then(toml::Value::as_bool),
                value.as_bool(),
            ) {
                (Some(stored), Some(running)) => toml::Value::Boolean(stored && running),
                _ => value.clone(),
            };
            written.insert(key.clone(), to_write);
            continue;
        }
        let default = serde_default(&full, key);
        let keep = default.is_none() || !value_is_default(&full, key, value, &ctx, &default);
        if keep {
            written.insert(key.clone(), value.clone());
        }
    }
    toml::to_string(&written).map_err(|e| invalid(&e))
}

impl Config {
    /// The compile isolation mode the node runs: the operator's choice, else
    /// the default ([`CompileIsolationMode::Enforce`]).
    pub fn compile_isolation_mode(&self) -> CompileIsolationMode {
        self.compile_isolation.unwrap_or_default()
    }

    pub fn transport_keypair(&self) -> &TransportKeypair {
        self.secrets.transport_keypair()
    }

    pub fn paths(&self) -> Arc<ConfigPaths> {
        self.config_paths.clone()
    }

    /// Resident memory profile for this node: [`MemoryProfile::Server`] for
    /// gateways and hosted-mode nodes, [`MemoryProfile::Desktop`] for
    /// background peers.
    pub(crate) fn memory_profile(&self) -> MemoryProfile {
        MemoryProfile::from_roles(self.is_gateway, self.ws_api.hosted_mode)
    }

    /// Effective memory limit in bytes for resident cache and pool-arena
    /// sizing, capped by [`Self::memory_profile`].
    pub(crate) fn effective_memory_limit_bytes(&self, fallback: usize) -> usize {
        let host_ram = crate::wasm_runtime::read_total_ram_bytes().unwrap_or(fallback);
        self.memory_profile().effective_memory_limit(host_ram)
    }

    /// Effective memory limit in bytes for QUIC endpoint buffer and
    /// connection-cap sizing, capped by [`Self::memory_profile`].
    pub(crate) fn effective_quic_memory_limit_bytes(&self) -> usize {
        let host_ram =
            crate::wasm_runtime::read_total_ram_bytes().unwrap_or(QUIC_FALLBACK_TOTAL_RAM);
        self.memory_profile().effective_quic_memory_limit(host_ram)
    }

    /// Executor pool size for this node, honoring [`Self::memory_profile`].
    pub(crate) fn runtime_pool_size(&self) -> NonZeroUsize {
        runtime_pool_size_for_profile(self.memory_profile())
    }

    /// QUIC endpoint settings sized against [`Self::effective_quic_memory_limit_bytes`].
    #[cfg(test)]
    pub(crate) fn quic_settings(&self) -> Option<crate::transport::quic::QuicSettings> {
        self.network_api
            .quic_settings_with_memory(self.effective_quic_memory_limit_bytes())
    }

    /// Connection limit sized against [`Self::effective_quic_memory_limit_bytes`].
    pub(crate) fn connection_limit(&self) -> ConnectionLimit {
        self.network_api
            .connection_limit_with_memory(self.effective_quic_memory_limit_bytes())
    }

    /// Report a loopback `network-address` that `build()` discarded from
    /// config.toml and re-derived (#5798).
    ///
    /// **Call this AFTER [`set_logger`]**, for the same reason as
    /// [`Config::log_client_api_exposure`]. It fires on ONE boot: `build()` has
    /// already rewritten config.toml with the new address, so if this line is
    /// lost the operator never learns their bind moved. That is why it runs
    /// straight after the logger exists, before anything at startup can fail.
    pub fn log_network_address_migration(&self) {
        if let Some(ignored) = self.network_api.dropped_persisted_loopback {
            tracing::warn!(
                %ignored,
                network_address = %self.network_api.address,
                config_file = %self.config_file_dir().join("config.toml").display(),
                "Ignoring network-address {ignored} from config.toml: a network listener \
                 bound to loopback cannot reach the public gateways (#5798). The value may \
                 have been written by an older `freenet local` run, a hand edit or an \
                 earlier --network-address flag. Will listen on {} instead. To keep a \
                 loopback address on a local or test network, pass --network-address (or \
                 set NETWORK_ADDRESS) together with --skip-load-from-network, both after \
                 the subcommand. --skip-load-from-network is remembered once set.",
                self.network_api.address
            );
        }
    }

    /// Warn that an empty `gateways.toml` does not isolate the node (#5552).
    ///
    /// **Call this AFTER [`set_logger`]**, like the other `log_*` replays here:
    /// `build()` runs with no subscriber, and the same boot then overwrites the
    /// file, so a warning lost here is lost for good.
    pub fn log_ignored_empty_gateways_file(&self) {
        if let Some(file) = &self.network_api.ignored_empty_gateways_file {
            tracing::warn!(
                file = %file.display(),
                "gateways.toml is an empty list, which does not isolate a node: it is \
                 ignored and will be overwritten with the network's gateway list (the \
                 remote index, or the built-in list if that is unreachable), and this \
                 node will join the network. To isolate a node, run with \
                 --skip-load-from-network (the network's gateway list is not fetched and \
                 gateways.toml is not rewritten) or use `freenet local` (a single node \
                 with no network)"
            );
        }
    }

    /// Report what `build()` decided about config.toml on this boot: a
    /// format-1 `compile-isolation = "off"` read as the old default, and a
    /// rewrite of the file that failed.
    ///
    /// **Call this AFTER [`set_logger`]**, for the same reason as
    /// [`Config::log_client_api_exposure`]: `build()` runs with no subscriber,
    /// so it records these on the config and this replays them. The legacy-off
    /// note normally fires on one boot (the file is rewritten without the key),
    /// so it is the operator's only notice that the mode changed. When the
    /// rewrite fails, the file stays format 1 and both notes repeat on every
    /// boot, which is accurate: the mode is re-derived from that file each time.
    ///
    /// The legacy-off note is INFO, not WARN: every release since `off` was
    /// first written wrote it whether or not the operator chose it, so it fires
    /// on nearly every upgraded node and is not a sign of a problem.
    pub fn log_config_file_notes(&self) {
        let config_file = self.config_file_dir().join("config.toml");
        let shared_file = self.config_dir().join("config.toml");
        if self.mode == OperationMode::Local && newer_than(&shared_file, &config_file) {
            // #6779: the shared file (the installed service's) changed after
            // this node's own file was written, and that change does not
            // reach local mode.
            tracing::info!(
                config_file = %config_file.display(),
                shared_config_file = %shared_file.display(),
                "the shared config file changed after freenet local's own file was \
                 written; freenet local reads only its own file (seeded once from the \
                 shared one), so that change does not apply here except \
                 telemetry-enabled = false"
            );
        }
        if self.compile_isolation_legacy_off {
            let now = if cfg!(target_os = "linux") {
                "This node now follows the default (enforce), which bounds contract \
                 compiles when the host has room for the worker."
            } else {
                "The default is enforce, which has no effect on this platform (Linux \
                 only)."
            };
            tracing::info!(
                config_file = %config_file.display(),
                "config.toml holds compile-isolation = \"off\" written automatically by a \
                 release before config format 2, when off was the default, so it is read \
                 as unset. {now} To keep off, pass --compile-isolation off, set \
                 FREENET_COMPILE_ISOLATION=off, or put config-format = {CONFIG_FORMAT} and \
                 compile-isolation = \"off\" in the file"
            );
        }
        if self.hosting_disk_legacy_default {
            tracing::info!(
                config_file = %config_file.display(),
                max_hosting_disk_bytes = self.max_hosting_disk,
                "config.toml holds max-hosting-disk = {} (32 GiB), written \
                 automatically by a release before config format {PRESENCE_CONFIG_FORMAT}, \
                 when 32 GiB was every node's default, so it is read as unset. This node \
                 now budgets at most {} bytes of disk for hosting (contract state, code and \
                 compile cache; the desktop default is {} bytes), and sheds any excess \
                 gradually. Space freed inside the contract database is reused before \
                 the file grows again. To host more, pass \
                 --max-hosting-disk <bytes>, set MAX_HOSTING_DISK, or set \
                 max-hosting-disk in the file",
                crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES,
                self.max_hosting_disk,
                crate::ring::default_max_hosting_disk_bytes_for_profile(MemoryProfile::Desktop)
            );
        }
        if let Some(error) = &self.config_read_fallback {
            tracing::warn!(
                config_file = %config_file.display(),
                %error,
                "config.toml did not parse with its default-valued settings removed, so \
                 they were read as set and the rewritten file keeps them; a later \
                 release's new default does not reach them until they are deleted"
            );
        }
        if let Some(error) = &self.persist_failed {
            tracing::warn!(
                config_file = %config_file.display(),
                %error,
                "could not rewrite config.toml; running with the resolved configuration \
                 and leaving the file as it is, so a setting given only on this start is \
                 not kept for the next one"
            );
        }
    }

    /// Warn that UDP-only transport settings will stop having any effect.
    ///
    /// **Call this AFTER [`set_logger`]**, like the other `log_*` replays here:
    /// `build()` runs with no subscriber, so a warning emitted there is lost.
    /// Called once per start. The settings keep their current effect until the
    /// legacy UDP transport is removed.
    pub fn log_udp_only_settings(&self) {
        let keys = self.network_api.udp_only_settings_in_use();
        if keys.is_empty() {
            return;
        }
        tracing::warn!(
            keys = %keys.join(", "),
            "These settings tune the legacy UDP transport, which a future release removes. \
             After that release they are accepted and ignored, so you can delete them \
             from your config."
        );
    }

    /// Report how the client (HTTP/WebSocket) API's exposure was decided.
    ///
    /// **Call this AFTER [`set_logger`].** These messages cannot live in
    /// `ConfigArgs::build()`, which runs before the global tracing subscriber
    /// is installed: emitted there they would be silently dropped, and the
    /// operator whose LAN clients just stopped connecting would get no
    /// explanation at all. `build()` records the decision on
    /// [`WebsocketApiConfig::exposure`] and this replays it.
    ///
    /// Three independent things get reported, in the order an operator needs
    /// them: what changed for this node, why the bind is wide if it is, and
    /// whether the resulting exposure is dangerous.
    pub fn log_client_api_exposure(&self) {
        let address = self.ws_api.address;

        // These three were UNNAMESPACED (`WS_API_ADDRESS`, `ALLOWED_HOST`,
        // `ALLOWED_SOURCE_CIDRS`) until GHSA-824h-7x5x-wfmf. That was survivable
        // while a network-mode node bound `::` anyway and they only shaped which
        // Host headers it accepted; it is not now that `--ws-api-address`
        // decides the socket directly, at the highest precedence, and
        // `--allowed-source-cidrs` decides whether it is wide. A stray value in
        // a shared container, CI runner or systemd environment could open the
        // API. They are namespaced, and a leftover old-style variable is
        // REPORTED rather than ignored — otherwise a working deployment goes
        // loopback-only with no explanation.
        for (legacy, replacement) in [
            ("WS_API_ADDRESS", "FREENET_WS_API_ADDRESS"),
            ("ALLOWED_HOST", "FREENET_ALLOWED_HOST"),
            ("ALLOWED_SOURCE_CIDRS", "FREENET_ALLOWED_SOURCE_CIDRS"),
        ] {
            if std::env::var_os(legacy).is_some() && std::env::var_os(replacement).is_none() {
                tracing::warn!(
                    legacy,
                    replacement,
                    "The environment variable `{legacy}` is no longer read (it was \
                     unnamespaced, and it can now decide whether the client API listens \
                     beyond this machine). Rename it to `{replacement}`."
                );
            }
        }
        // These two branches report the SAME event — a persisted address was
        // dropped and re-derived — in the two directions it can go. They are
        // deliberately separate messages rather than one message plus a filter,
        // and the history is worth keeping.
        //
        // An earlier cut emitted only the narrowing text and fired it whenever
        // anything was dropped, so a node that dropped a loopback value and then
        // auto-widened printed "clients on other machines can no longer reach
        // this node" directly above "bound to all interfaces". The fix applied to
        // that contradiction was to SUPPRESS the first line for the widening
        // case — which silenced the only notice that a node someone had pinned
        // to loopback was now listening on every interface, and that widening
        // then went unnoticed through two further rounds of review.
        //
        // The lesson, because the next person to hit a noisy contradiction will
        // reach for the same fix: a contradictory pair of log lines is evidence
        // that the code does two DIFFERENT things on one path. Make each message
        // say which one happened. Never silence one of them — the branch you
        // suppress is the one nobody will hear about again.
        if let Some(persisted) = self.ws_api.exposure.dropped_persisted_address {
            if address.is_loopback() {
                // warn!, not info!: this fires on ONE boot and never again (from
                // boot 2 the persisted value re-derives to itself and is not
                // reported). For a remote gateway whose operator finds out days
                // later when a client fails, this line is the whole
                // explanation, so it must not rank below the exposure warning
                // that fires for the comparatively safe case.
                tracing::warn!(
                    %persisted,
                    resolved = %address,
                    "The client API now defaults to loopback, so the `ws-api-address` \
                     previously auto-written to config.toml has been re-derived. Clients \
                     on OTHER machines can no longer reach this node's API. If they \
                     should, add --ws-api-address :: to the node's invocation and KEEP it \
                     there — a value only persisted in config.toml is not enough, because \
                     this code cannot tell its own past output from your choice. On a \
                     systemd install add it with `systemctl edit` as a drop-in; do not \
                     hand-edit the generated unit, which marks it user-modified and opts \
                     this node out of future unit updates."
                );
            } else {
                // The opposite direction, and the one a hardening change owes an
                // operator loudly: their config named a LOOPBACK address, and we
                // dropped it (this code writes that value itself, so it cannot be
                // told from an operator's choice) and then widened on the CIDR
                // grant. The socket is more exposed than the config it replaced.
                tracing::warn!(
                    %persisted,
                    resolved = %address,
                    "The loopback `ws-api-address` in config.toml was re-derived — this \
                     code writes that value itself, so it cannot be distinguished from a \
                     deliberate pin — and --allowed-source-cidrs then widened the bind. \
                     The client API is now reachable from OTHER machines, which the \
                     config file alone said it should not be. Pass --ws-api-address \
                     explicitly to pin it either way."
                );
            }
        }
        if self.ws_api.exposure.source == WsApiAddressSource::AutoWidened {
            tracing::info!(
                %address,
                "Client API bound to all interfaces because --allowed-source-cidrs is \
                 set, preserving an invocation that relied on the old network-mode \
                 default (that flag is inert on a loopback socket). The default is now \
                 loopback; pass --ws-api-address explicitly to override this either \
                 way, and keep the flag in the invocation — a grant left only in \
                 config.toml does not widen a later boot."
            );
        }
        if let Some(reason) = ws_api_shares_one_namespace_with_remote_clients(
            self.ws_api.hosted_mode,
            address,
            &self.ws_api.allowed_hosts,
        ) {
            tracing::warn!(
                %address,
                allowed_hosts = ?self.ws_api.allowed_hosts,
                hosted_mode = self.ws_api.hosted_mode,
                "Client API exposure: {reason}. On a node that is not in hosted mode, a \
                 connection drives this node's SHARED namespace and can read and modify \
                 its contract state, identities and keys. Bind loopback \
                 (--ws-api-address ::1) unless you intend this."
            );
        }
    }
}

/// `-h` text for `--max-number-of-connections`.
fn max_connections_help_summary() -> String {
    format!(
        "Maximum allowed connections for the ring topology. \
         Default: {DEFAULT_MAX_CONNECTIONS} for regular peers, \
         {DEFAULT_GATEWAY_MAX_CONNECTIONS} for gateways"
    )
}

/// `--help` text for `--max-number-of-connections`.
fn max_connections_long_help() -> String {
    format!(
        "{summary}.\n\n\
         While this node carries data on QUIC (`transport-quic` prefer with a \
         data share above 0), it is lowered to what QUIC's per-connection memory \
         fits in an eighth of the node's effective QUIC memory limit (about 48 at \
         1 GiB, 80 at 2 GiB, 161 at 4 GiB; desktop peers cap effective QUIC \
         memory at 2 GiB so {DEFAULT_MAX_CONNECTIONS} is kept on >=2 GiB machines \
         while explicit values above 80 are capped at 80; gateways and hosted-mode \
         servers scale with full RAM, so {DEFAULT_GATEWAY_MAX_CONNECTIONS} fits \
         from about 5 GiB up), with a line in the log, but never below \
         min-number-of-connections. The configured value is kept.",
        summary = max_connections_help_summary()
    )
}

#[derive(clap::Parser, Debug, Default, Clone, Serialize, Deserialize)]
pub struct NetworkArgs {
    /// Address to bind to for the network event listener, default is :: (dual-stack)
    #[arg(
        name = "network_address",
        long = "network-address",
        env = "NETWORK_ADDRESS"
    )]
    #[serde(rename = "network-address", skip_serializing_if = "Option::is_none")]
    pub address: Option<IpAddr>,

    /// Port to bind for the network event listener, default is 31337
    #[arg(long, env = "NETWORK_PORT")]
    #[serde(rename = "network-port", skip_serializing_if = "Option::is_none")]
    pub network_port: Option<u16>,

    /// Public address for the network. Required for gateways.
    #[arg(long = "public-network-address", env = "PUBLIC_NETWORK_ADDRESS")]
    #[serde(
        rename = "public-network-address",
        skip_serializing_if = "Option::is_none"
    )]
    pub public_address: Option<IpAddr>,

    /// Public port for the network. Required for gateways.
    #[arg(long = "public-network-port", env = "PUBLIC_NETWORK_PORT")]
    #[serde(
        rename = "public-network-port",
        skip_serializing_if = "Option::is_none"
    )]
    pub public_port: Option<u16>,

    /// Whether the node is a gateway or not.
    /// If the node is a gateway, it will be able to accept connections from other nodes.
    #[arg(long)]
    pub is_gateway: bool,

    /// Skip fetching the remote gateway index.
    ///
    /// This is how to run an isolated node on a custom gateway set: an empty
    /// gateways.toml does not isolate a node, because without this flag the
    /// network's gateway list (remote index, or the built-in list) replaces the
    /// local one and the file is overwritten. For a single node with no network
    /// at all, use `freenet local`.
    ///
    /// The on-disk gateways.toml cache is also skipped in two cases: when the
    /// node is a gateway (`--is-gateway`), which always runs isolated under this
    /// flag, and when an explicit `--gateway` entry is supplied, in which case
    /// the command-line entries replace the cache. A non-gateway peer with no
    /// `--gateway` entry still reads gateways.toml.
    // Any hidden `--gateways` JSON entries are honored in all three cases, and
    // merged with the cache in the last one. That last case preserves the
    // contract test harnesses rely on (e.g. freenet-test-network), which
    // pre-populate gateways.toml via `--config-dir`.
    #[arg(long)]
    pub skip_load_from_network: bool,

    /// Optional list of gateways to connect to in network mode. Used for testing purposes.
    #[arg(long, hide = true)]
    pub gateways: Option<Vec<String>>,

    /// Gateway peers to connect to, specified as "ip:port,pubkey".
    /// The pubkey is the gateway's 32-byte X25519 public key, as 64 hex
    /// characters or in base58.
    /// Can be repeated: --gateway "1.2.3.4:31337,abcd..." --gateway "5.6.7.8:31337,ef01..."
    #[arg(long)]
    #[serde(rename = "gateway", skip_serializing_if = "Option::is_none")]
    pub gateway: Option<Vec<String>>,

    /// Optional location of the node, this is to be able to deterministically set locations for gateways for testing purposes.
    #[arg(long, hide = true, env = "LOCATION")]
    pub location: Option<f64>,

    /// Ignores protocol version failures, continuing to run the node if there is a mismatch with the gateway.
    #[arg(long)]
    pub ignore_protocol_checking: bool,

    /// Bandwidth limit for large streaming data transfers, in bytes per second.
    /// Applies only to the streaming path used for large transfers; the general
    /// packet rate limiter is currently disabled for reliability reasons.
    /// Applies to each connection separately and caps the congestion
    /// controller's rate: it can lower a connection's rate, never raise it, and
    /// N connections may send up to N times this. Short messages, ACKs and
    /// retransmits are not paced. To limit what the node sends as a whole, use
    /// --total-bandwidth-limit, which overrides this unless it is 0.
    /// 0 means unset; a value below 64 KiB/s (65,536 bytes/second) is raised to
    /// it with a warning. Low limits slow large transfers in proportion, and
    /// very large ones (multi-MB contract states) can miss their deadlines.
    /// Default: unset. Regular peers without `--bandwidth-limit` use the 1 MB/s
    /// default `--total-bandwidth-limit`; on gateways, `--hosted-mode` servers,
    /// or nodes with `--total-bandwidth-limit 0`, each connection is paced at
    /// the congestion controller's rate (1.25 MB/s for `fixedrate`).
    #[arg(long)]
    pub bandwidth_limit: Option<usize>,

    /// Cap on everything this node sends over UDP, in bytes per second,
    /// across all connections: data, handshakes, ACKs, keepalives and
    /// retransmissions. Each connection is also paced at
    /// max(total / active_connections, min_per_connection).min(total)
    /// (at the 1 MB/s default, `DEFAULT_MIN_PER_CONNECTION` is also 1 MB/s, so
    /// the node-wide egress cap enforces multi-connection sharing).
    /// Overrides the per-connection `--bandwidth-limit` when explicitly set
    /// to a non-zero value. Set to 0 to disable the node-wide cap (no cap
    /// and no per-connection share on UDP or QUIC, and `--bandwidth-limit`, if
    /// set, then applies to both transports).
    /// Default: 1 MB/s (1,000,000 bytes/second) for regular peers unless
    /// `--bandwidth-limit` is set; uncapped for gateways (`--is-gateway`) and
    /// `--hosted-mode` servers.
    #[arg(long)]
    #[serde(
        rename = "total-bandwidth-limit",
        skip_serializing_if = "Option::is_none"
    )]
    pub total_bandwidth_limit: Option<usize>,

    /// Minimum pacing rate per connection when using total_bandwidth_limit
    /// (bytes/sec). Prevents connection starvation when many connections are
    /// active. Never takes the node above total_bandwidth_limit, and is
    /// clamped to it. Default: 1 MB/s (1,000,000 bytes/second)
    #[arg(long)]
    #[serde(
        rename = "min-bandwidth-per-connection",
        skip_serializing_if = "Option::is_none"
    )]
    pub min_bandwidth_per_connection: Option<usize>,

    /// List of IP:port addresses to refuse connections to/from.
    #[arg(long, num_args = 0..)]
    pub blocked_addresses: Option<Vec<SocketAddr>>,

    /// Capacity for the event loop notification and op execution channels.
    /// Default: 2048. Increase under sustained multi-client load to reduce
    /// channel saturation and associated context-switch spikes.
    #[arg(long, env = "EVENT_LOOP_CHANNEL_CAPACITY")]
    #[serde(
        rename = "event-loop-channel-capacity",
        skip_serializing_if = "Option::is_none"
    )]
    pub event_loop_channel_capacity: Option<usize>,

    /// Maximum number of concurrent transient connections accepted by a gateway.
    #[arg(long, env = "TRANSIENT_BUDGET")]
    #[serde(rename = "transient-budget", skip_serializing_if = "Option::is_none")]
    pub transient_budget: Option<usize>,

    /// Time (in seconds) after which an unpromoted transient connection is counted
    /// as expired. Its transport stays open, and its slot in the transient budget
    /// is held until it is promoted or closed.
    #[arg(long, env = "TRANSIENT_TTL_SECS")]
    #[serde(rename = "transient-ttl-secs", skip_serializing_if = "Option::is_none")]
    pub transient_ttl_secs: Option<u64>,

    /// Minimum desired connections for the ring topology. Defaults to
    /// [`DEFAULT_MIN_CONNECTIONS`].
    // The help text is built from the constant so it cannot drift from it (#6133).
    #[arg(
        long = "min-number-of-connections",
        env = "MIN_NUMBER_OF_CONNECTIONS",
        help = format!(
            "Minimum desired connections for the ring topology. \
             Defaults to {DEFAULT_MIN_CONNECTIONS}"
        )
    )]
    #[serde(
        rename = "min-number-of-connections",
        skip_serializing_if = "Option::is_none"
    )]
    pub min_connections: Option<usize>,

    /// Maximum allowed connections for the ring topology. Defaults to
    /// [`DEFAULT_MAX_CONNECTIONS`] for regular peers and
    /// [`DEFAULT_GATEWAY_MAX_CONNECTIONS`] for gateways, and may be lowered
    /// while QUIC carries data.
    // The help text is built from the constants so it cannot drift from them.
    #[arg(
        long = "max-number-of-connections",
        env = "MAX_NUMBER_OF_CONNECTIONS",
        help = max_connections_help_summary(),
        long_help = max_connections_long_help()
    )]
    #[serde(
        rename = "max-number-of-connections",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_connections: Option<usize>,

    /// Threshold in bytes above which streaming transport is used.
    /// Default: 65536 (64KB)
    #[arg(long, env = "STREAMING_THRESHOLD")]
    #[serde(
        rename = "streaming-threshold",
        skip_serializing_if = "Option::is_none"
    )]
    pub streaming_threshold: Option<usize>,

    /// Minimum ssthresh floor for LEDBAT timeout recovery (bytes).
    ///
    /// On high-latency paths (>100ms RTT), repeated timeouts can cause ssthresh
    /// to collapse to ~5KB, severely limiting throughput recovery.
    /// Setting a higher floor prevents this "ssthresh death spiral".
    ///
    /// Recommended values by network type:
    /// - LAN (<10ms RTT): None (use default)
    /// - Regional (10-50ms): None (use default)
    /// - Continental (50-100ms): 51200 (50KB)
    /// - Intercontinental (100-200ms): 102400-512000 (100KB-500KB)
    /// - Satellite (500ms+): 524288-2097152 (500KB-2MB)
    ///
    /// Default: None (uses spec-compliant 2*min_cwnd ≈ 5.7KB floor)
    #[arg(long, env = "LEDBAT_MIN_SSTHRESH")]
    #[serde(
        rename = "ledbat-min-ssthresh",
        skip_serializing_if = "Option::is_none"
    )]
    pub ledbat_min_ssthresh: Option<usize>,

    /// Congestion control algorithm for transport connections.
    ///
    /// Available algorithms:
    /// - `fixedrate` (default): Fixed-rate transmission at 10 Mbps per connection, ignores network feedback
    /// - `bbr`: BBR (Bottleneck Bandwidth and RTT) - model-based, tolerates packet loss
    /// - `ledbat`: LEDBAT++ - delay-based, yields to foreground traffic
    ///
    /// Default: `fixedrate` (most stable for production)
    #[arg(long, env = "FREENET_CONGESTION_CONTROL")]
    #[serde(rename = "congestion-control", skip_serializing_if = "Option::is_none")]
    pub congestion_control: Option<String>,

    /// BBR startup minimum pacing rate (bytes/sec).
    ///
    /// Only used when congestion_control is set to "bbr".
    /// Lower values are safer for virtualized/constrained network environments (like CI).
    ///
    /// Default: 25 MB/s (25_000_000 bytes/sec)
    #[arg(long, env = "FREENET_BBR_STARTUP_RATE")]
    #[serde(rename = "bbr-startup-rate", skip_serializing_if = "Option::is_none")]
    pub bbr_startup_rate: Option<u64>,

    /// QUIC transport (#5940): `off`, `shadow` or `prefer`. Unset means
    /// `prefer` on every platform.
    ///
    /// `shadow` builds a QUIC endpoint on the network port and upgrades
    /// connections to peers that also run it to a QUIC path. The path carries
    /// control frames only, so all traffic stays on the existing transport.
    /// `prefer` also negotiates data with a share of pairs (`quic-data-percent`,
    /// or this release's share: its data ramp, or 0 when it has none), and a
    /// pair where both sides did
    /// sends its traffic on the path. `off` builds no endpoint. An unknown value is treated as `off`,
    /// with a warning in the log.
    #[arg(long, env = "FREENET_TRANSPORT_QUIC", value_name = "off|shadow|prefer")]
    #[serde(rename = "transport-quic", skip_serializing_if = "Option::is_none")]
    pub transport_quic: Option<String>,

    /// The most QUIC paths this node holds at once, counting paths being
    /// offered or dialed (#5940).
    ///
    /// Default: the node's connection limit (`max-number-of-connections`,
    /// lowered for QUIC memory while the node may carry data); a larger value
    /// is lowered to it, and 0 turns QUIC upgrades off. A value that is not a whole number is
    /// ignored with a warning in the log.
    #[arg(
        long = "quic-max-paths",
        env = "FREENET_QUIC_MAX_PATHS",
        value_name = "N"
    )]
    #[serde(
        default,
        rename = "quic-max-paths",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "lenient_count::deserialize",
        serialize_with = "lenient_count::serialize"
    )]
    pub quic_max_paths: Option<String>,

    /// The share of pairs, from 0 to 100, that this node offers to carry data
    /// on QUIC with (#5940), in place of this release's own share. Only this
    /// node's own half: a pair carries data only if both sides say so. Takes
    /// effect with `transport-quic = "prefer"`. A value that cannot be read is
    /// ignored with a warning in the log. For test runs: setting it to 100 makes a
    /// `prefer` node say it accepts data from every peer, and send its own data on
    /// QUIC to every peer that says the same.
    #[arg(
        long = "quic-data-percent",
        env = "FREENET_QUIC_DATA_PERCENT",
        value_name = "PERCENT"
    )]
    #[serde(
        default,
        rename = "quic-data-percent",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "lenient_count::deserialize",
        serialize_with = "lenient_count::serialize"
    )]
    pub quic_data_percent: Option<String>,

    /// The share of QUIC connections, from 0 to 100, whose congestion control
    /// does not take the path's measured random-loss floor as congestion
    /// (FloorGate, #6641). The rest use the loss gate. Chosen per connection
    /// from this node's key and the peer's address. Applies only while the
    /// node may carry data on QUIC (`transport-quic` prefer with a data share
    /// above 0). Unset means the default (10). 0 turns FloorGate off, and so
    /// does a value that cannot be read (`off`, `false`, `-1`, `100%`, or an
    /// empty string), with a warning in the log.
    #[arg(
        long = "quic-floor-gate-percent",
        env = "FREENET_QUIC_FLOOR_GATE_PERCENT",
        value_name = "PERCENT"
    )]
    #[serde(
        default,
        rename = "quic-floor-gate-percent",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "lenient_count::deserialize",
        serialize_with = "lenient_count::serialize"
    )]
    pub quic_floor_gate_percent: Option<String>,

    /// Run QUIC even when the crash-loop breaker would keep it off.
    ///
    /// After two short runs in a row that each panicked in QUIC code, a
    /// peer starts with QUIC off for 24 hours. A gateway on Linux or macOS does so
    /// when a run with QUIC enabled ends abnormally, and a gateway on
    /// Windows, or on any platform with no boot identity, after three such
    /// short runs, in both cases for 15
    /// minutes, doubling on repeat trips up to 4 hours (a gateway whose
    /// service unit sets FREENET_SUPERVISED=1 restarts itself at the end).
    /// Set this to run QUIC anyway. A start with this
    /// set erases the trip: removing it later does not bring the cooldown
    /// back. Default: false.
    ///
    /// Works as a bare flag after the subcommand: `--quic-ignore-crash-breaker`
    /// turns it on, `--quic-ignore-crash-breaker=false` turns it off. Before
    /// the subcommand give the value (`--quic-ignore-crash-breaker=true`). The environment
    /// variable also accepts `1`/`0`, `yes`/`no` and `on`/`off`, so a value
    /// written for another tool cannot fail argument parsing and make a
    /// supervised node restart-loop.
    #[arg(
        long = "quic-ignore-crash-breaker",
        env = "FREENET_QUIC_IGNORE_CRASH_BREAKER",
        num_args = 0..=1,
        default_missing_value = "true",
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    #[serde(
        rename = "quic-ignore-crash-breaker",
        skip_serializing_if = "Option::is_none"
    )]
    pub quic_ignore_crash_breaker: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InlineGwConfig {
    /// Address of the gateway.
    pub address: SocketAddr,

    /// Path to the public key of the gateway (an X25519 key as 64 hex
    /// characters or base58, see [`TransportPublicKey::from_text`]).
    ///
    /// Deliberately NO `public-key` alias, unlike [`GatewayConfig`]: this is
    /// the hidden `--gateways` JSON flag, emitted only by test harnesses, so a
    /// second spelling buys nothing — while accepting one would re-create the
    /// fatal `duplicate field` case in the one place `redundant_key_spellings`
    /// does not reach.
    #[serde(rename = "public_key")]
    pub public_key_path: PathBuf,

    /// Optional location of the gateway. Necessary for deterministic testing.
    pub location: Option<f64>,
}

/// Turn `("host:port", key)` entries (see [`FALLBACK_GATEWAYS`]; the key is hex
/// or base58, see [`TransportPublicKey::from_text`]) into gateway configs,
/// writing each key, as hex, to `secrets_dir` where `NodeConfig` reads gateway
/// keys from.
///
/// Never fails: this is a last resort, so it must not turn a startup that
/// worked without it into one that does not. An entry with a malformed key (a
/// build defect; `fallback_gateways_are_well_formed` keeps the shipped list
/// clean) or whose key file cannot be written (read-only or full secrets dir)
/// is skipped with a log, and the cache or the other entries may still
/// bootstrap the node.
fn compiled_fallback_gateways(entries: &[(&str, &str)], secrets_dir: &Path) -> Gateways {
    let mut gateways = Vec::with_capacity(entries.len());
    for &(hostname, key_text) in entries {
        let key = match TransportPublicKey::from_text(key_text) {
            Ok(key) => key,
            Err(error) => {
                tracing::error!(
                    hostname,
                    error = %error,
                    "Compiled-in fallback gateway has an invalid public key; skipping it"
                );
                continue;
            }
        };
        // Hex-encode the address so the filename is safe on every platform.
        let key_path = secrets_dir.join(format!("fallback_gw_{}.pub", hex::encode(hostname)));
        if let Err(error) = fs::create_dir_all(secrets_dir)
            .and_then(|()| fs::write(&key_path, hex::encode(key.as_bytes())))
        {
            tracing::warn!(
                hostname,
                file = ?key_path,
                error = %error,
                "Could not write compiled-in fallback gateway key; skipping it"
            );
            continue;
        }
        gateways.push(GatewayConfig {
            address: Address::Hostname(hostname.to_string()),
            public_key_path: key_path,
            location: None,
            native: false,
        });
    }
    Gateways { gateways }
}

/// Parse a `--gateway` value in the format "ip:port,pubkey".
///
/// Validates the socket address and the 32-byte X25519 public key (64 hex
/// characters or base58, see [`TransportPublicKey::from_text`]), writes the key
/// as hex to a file in `secrets_dir`, and returns a `GatewayConfig`.
fn parse_gateway(input: &str, secrets_dir: &Path) -> anyhow::Result<GatewayConfig> {
    let (addr_str, key_text) = input.split_once(',').ok_or_else(|| {
        anyhow::anyhow!("Invalid --gateway format: expected \"ip:port,pubkey\", got \"{input}\"")
    })?;

    let addr: SocketAddr = addr_str
        .trim()
        .parse()
        .map_err(|e| anyhow::anyhow!("Invalid socket address \"{addr_str}\" in --gateway: {e}"))?;

    let key = TransportPublicKey::from_text(key_text).map_err(|e| {
        anyhow::anyhow!("Invalid public key in --gateway (64 hex characters or base58): {e}")
    })?;
    // Written as hex, whatever the operator typed: a release before base58
    // support (crash-loop rollback can reinstall one) reads only hex.
    let key_hex = hex::encode(key.as_bytes());

    // Write the key to secrets_dir so NodeConfig::new can load it.
    fs::create_dir_all(secrets_dir)?;
    // Use hex-encoded address for the filename to avoid IPv6 bracket/colon issues
    let key_filename = format!("cli_gw_{}.pub", hex::encode(addr.to_string()));
    let key_path = secrets_dir.join(&key_filename);

    // Write with restricted permissions from the start to avoid a TOCTOU window
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&key_path)?;
        file.write_all(key_hex.as_bytes())?;
    }
    #[cfg(not(unix))]
    {
        fs::write(&key_path, &key_hex)?;
    }

    Ok(GatewayConfig {
        address: Address::HostAddress(addr),
        public_key_path: key_path,
        location: None,
        native: false,
    })
}

impl NetworkArgs {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        if self.is_gateway {
            // A gateway advertises its own identity (peer_id) from its public
            // address + port and, unlike a NAT'd peer, can never learn or
            // correct it later. Require both explicitly; otherwise peer_id is
            // None and the gateway boots with no ring location. See #4324.
            if self.public_address.is_none() {
                return Err(anyhow::anyhow!(
                    "Gateway nodes must specify a public network address (--public-network-address)"
                ));
            }
            if self.public_port.is_none() {
                return Err(anyhow::anyhow!(
                    "Gateway nodes must specify a public network port (--public-network-port)"
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetworkApiConfig {
    /// Address to listen to locally
    #[serde(default = "default_listening_address", rename = "network-address")]
    pub address: IpAddr,

    /// Port to expose api on
    #[serde(default = "default_network_api_port", rename = "network-port")]
    pub port: u16,

    /// Public external address for the network, mandatory for gateways.
    #[serde(
        rename = "public_network_address",
        alias = "public-network-address",
        skip_serializing_if = "Option::is_none"
    )]
    pub public_address: Option<IpAddr>,

    /// Public external port for the network, mandatory for gateways.
    /// Both kebab spellings are accepted: `public-network-port` (which matches
    /// the `--public-network-port` flag and is the key this will be WRITTEN as
    /// once #5130 lands) and the direct `public-port`.
    #[serde(
        rename = "public_port",
        alias = "public-network-port",
        alias = "public-port",
        skip_serializing_if = "Option::is_none"
    )]
    pub public_port: Option<u16>,

    /// Whether to ignore protocol version compatibility routine while initiating connections.
    #[serde(skip)]
    pub ignore_protocol_version: bool,

    /// Bandwidth limit per connection for data transfers (in bytes per second).
    /// NOTE: This applies to each connection independently - N connections may use
    /// N * bandwidth_limit total. It caps the congestion controller's rate for
    /// streamed transfers (short messages, ACKs and retransmits are not paced), so it
    /// can lower a connection's rate but never raise it. A value of 0 is treated as unset,
    /// and one below `MIN_BANDWIDTH_LIMIT` (64 KiB/s) is raised to it
    /// (`NetworkApiConfig::transport_bandwidth_limit`).
    /// Default: None. Regular peers without `bandwidth_limit` use the 1 MB/s
    /// default `total_bandwidth_limit`; on gateways, hosted nodes, or nodes
    /// with `total_bandwidth_limit = 0`, each connection is paced at the
    /// congestion controller's rate (`1.25 MB/s` for `fixedrate`).
    ///
    /// If `total_bandwidth_limit` is explicitly set and non-zero, this field
    /// is ignored and per-connection rates come from the global bandwidth pool.
    #[serde(alias = "bandwidth-limit", skip_serializing_if = "Option::is_none")]
    pub bandwidth_limit: Option<usize>,

    /// Cap on everything the node sends over UDP, across ALL connections (in
    /// bytes per second of UDP payload): stream data, short messages,
    /// handshakes, ACKs, keepalives and retransmissions. Every datagram is
    /// charged to one node-wide token bucket (`transport::egress_cap`);
    /// stream fragments wait for it, and the rest is sent at once and paid
    /// back by later waits, so the cap holds on average. A cap too low for
    /// the number of concurrent streams fails streams (see the bandwidth
    /// configuration guide). When active, individual connection rates are
    /// derived from `max(total / active_connections, min_per_connection).min(total)`.
    /// When explicitly set to a non-zero value, this overrides the
    /// per-connection `bandwidth_limit`.
    ///
    /// Example: With 50 MB/s total and 5 connections, each gets 10 MB/s.
    /// A value of 0 explicitly disables the node-wide cap.
    /// Default when omitted: `DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT` (1 MB/s) for
    /// regular peers (unless `bandwidth_limit` is explicitly set); uncapped
    /// (`None`) for gateways and `--hosted-mode` servers (#6045).
    #[serde(
        alias = "total-bandwidth-limit",
        skip_serializing_if = "Option::is_none"
    )]
    pub total_bandwidth_limit: Option<usize>,

    /// Minimum bandwidth per connection when using `total_bandwidth_limit` (bytes/sec).
    /// Prevents connection starvation when many connections are active.
    ///
    /// If `total / N < min`, each connection is paced at `min`, but the
    /// node-wide cap still holds the node at `total`: the minimum is a pacing
    /// floor inside the total, not an allowance above it. A minimum above the
    /// total is clamped to the total.
    /// Default: 1 MB/s (1,000,000 bytes/second)
    #[serde(
        alias = "min-bandwidth-per-connection",
        skip_serializing_if = "Option::is_none"
    )]
    pub min_bandwidth_per_connection: Option<usize>,

    /// List of IP:port addresses to refuse connections to/from.
    #[serde(alias = "blocked-addresses", skip_serializing_if = "Option::is_none")]
    pub blocked_addresses: Option<HashSet<SocketAddr>>,

    /// Capacity for the event loop notification and op execution channels.
    /// Default: 2048. Increase under sustained multi-client load to reduce
    /// channel saturation and associated context-switch spikes.
    #[serde(
        default = "default_event_loop_channel_capacity",
        alias = "event-loop-channel-capacity"
    )]
    pub event_loop_channel_capacity: usize,

    /// Maximum number of concurrent transient connections accepted by a gateway.
    #[serde(default = "default_transient_budget", rename = "transient-budget")]
    pub transient_budget: usize,

    /// Time (in seconds) after which an unpromoted transient connection is counted
    /// as expired. Its transport stays open, and its slot in the transient budget
    /// is held until it is promoted or closed.
    #[serde(default = "default_transient_ttl_secs", rename = "transient-ttl-secs")]
    pub transient_ttl_secs: u64,

    /// Minimum desired connections for the ring topology.
    #[serde(
        default = "default_min_connections",
        rename = "min-number-of-connections"
    )]
    pub min_connections: usize,

    /// Maximum allowed connections for the ring topology.
    #[serde(
        default = "default_max_connections",
        rename = "max-number-of-connections"
    )]
    pub max_connections: usize,

    /// Threshold in bytes above which streaming transport is used.
    /// Default: 65536 (64KB)
    #[serde(
        default = "default_streaming_threshold",
        rename = "streaming-threshold"
    )]
    pub streaming_threshold: usize,

    /// Minimum ssthresh floor for LEDBAT timeout recovery (bytes).
    ///
    /// On high-latency paths (>100ms RTT), repeated timeouts can cause ssthresh
    /// to collapse to ~5KB, severely limiting throughput recovery.
    /// Setting a higher floor prevents this "ssthresh death spiral".
    ///
    /// Default: 102400 (100KB) - suitable for intercontinental connections.
    /// Set to None for LAN-only deployments.
    #[serde(
        default = "default_ledbat_min_ssthresh",
        rename = "ledbat-min-ssthresh",
        skip_serializing_if = "Option::is_none"
    )]
    pub ledbat_min_ssthresh: Option<usize>,

    /// Congestion control algorithm for transport connections.
    ///
    /// Available algorithms:
    /// - `fixedrate` (default): Fixed-rate transmission at 10 Mbps per connection
    /// - `bbr`: BBR (Bottleneck Bandwidth and RTT)
    /// - `ledbat`: LEDBAT++ (Low Extra Delay Background Transport)
    #[serde(default = "default_congestion_control", rename = "congestion-control")]
    pub congestion_control: String,

    /// BBR startup minimum pacing rate (bytes/sec).
    ///
    /// Only used when congestion_control is "bbr".
    #[serde(
        default = "default_bbr_startup_rate",
        rename = "bbr-startup-rate",
        skip_serializing_if = "Option::is_none"
    )]
    pub bbr_startup_rate: Option<u64>,

    /// QUIC transport (#5940): `off`, `shadow` or `prefer`; unset reads as
    /// `QuicMode::default_mode` (prefer on every platform). Kept as written, so a value from a later release
    /// round-trips; see `NodeConfig::quic_settings` for how it is read.
    #[serde(
        default,
        rename = "transport-quic",
        skip_serializing_if = "Option::is_none"
    )]
    pub transport_quic: Option<String>,

    /// The most QUIC paths this node holds at once (#5940), stored as text so
    /// a value this binary cannot parse does not stop it from starting (as
    /// with `transport-quic`). An integer or string is kept as written; a
    /// bool or float is kept as its text, and an array, table or datetime as
    /// a placeholder ([`lenient_count`]). Read through
    /// `NetworkApiConfig::quic_max_paths_with_memory`.
    #[serde(
        default,
        rename = "quic-max-paths",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "lenient_count::deserialize",
        serialize_with = "lenient_count::serialize"
    )]
    pub quic_max_paths: Option<String>,

    /// This node's share of pairs for carrying data on QUIC (#5940), stored as
    /// text like `quic_max_paths`. Read through
    /// `NetworkApiConfig::quic_data_percent`.
    #[serde(
        default,
        rename = "quic-data-percent",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "lenient_count::deserialize",
        serialize_with = "lenient_count::serialize"
    )]
    pub quic_data_percent: Option<String>,

    /// The share of QUIC connections that run FloorGate (#6641), stored as
    /// text like `quic_max_paths`. Read through
    /// `NetworkApiConfig::quic_floor_gate_percent`.
    #[serde(
        default,
        rename = "quic-floor-gate-percent",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "lenient_count::deserialize",
        serialize_with = "lenient_count::serialize"
    )]
    pub quic_floor_gate_percent: Option<String>,

    /// Run QUIC even when the crash-loop breaker would keep it off
    /// (`transport::quic::breaker`). Default false.
    #[serde(
        default,
        rename = "quic-ignore-crash-breaker",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub quic_ignore_crash_breaker: bool,

    /// When true, this node is part of a local/test network and does not load
    /// gateways from the public remote index. Used to disable the relay-ready
    /// gate and other production-only features. The on-disk gateways.toml is
    /// also skipped in two cases: when `is_gateway` is true (isolated
    /// gateway), and when an explicit `--gateway` CLI entry is supplied. With
    /// neither, the on-disk gateways.toml is still read — the test-harness
    /// contract preserved for callers like freenet-test-network's Docker NAT
    /// path that pre-populate the file in a custom `--config-dir`.
    #[serde(default, alias = "skip-load-from-network")]
    pub skip_load_from_network: bool,

    /// A loopback `network-address` read from `config.toml` and discarded
    /// because it is a value this code may have written itself, so the bind
    /// was re-derived (#5798).
    ///
    /// Recorded, NOT logged: `build()` runs before the tracing subscriber is
    /// installed, so [`Config::log_network_address_migration`] reports it.
    /// `Some` only on the boot that moved the bind; the next boot reads back
    /// the re-derived value.
    #[serde(skip)]
    pub dropped_persisted_loopback: Option<IpAddr>,

    /// The `gateways.toml` that held an explicitly empty list on a
    /// network-mode boot without `--skip-load-from-network` (#5552). The node
    /// replaces that list, so the file does not isolate it.
    ///
    /// Recorded, NOT logged: `build()` runs before the tracing subscriber is
    /// installed, so [`Config::log_ignored_empty_gateways_file`] reports it.
    #[serde(skip)]
    pub ignored_empty_gateways_file: Option<PathBuf>,
}

impl NetworkApiConfig {
    /// The `total-bandwidth-limit` the node applies (#6045):
    /// - `Some(0)` -> `None` (explicitly unlimited: builds no egress cap, no
    ///   global pool, and no per-connection share, and `bandwidth-limit`
    ///   applies if set).
    /// - `Some(total)` (`total > 0`) -> `Some(total)`.
    /// - `None` (omitted in CLI and `config.toml`):
    ///   - `None` for gateways (`is_gateway == true`) and hosted-mode servers
    ///     (`hosted_mode == true`, e.g. `web.freenet.org`), which serve many
    ///     users and remain uncapped unless configured.
    ///   - `None` when a non-zero per-connection `bandwidth-limit` is
    ///     explicitly configured, so the default total cap does not silently
    ///     override it.
    ///   - `Some(DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT)` (1 MB/s) for regular peers.
    pub(crate) fn effective_total_bandwidth_limit(
        &self,
        is_gateway: bool,
        hosted_mode: bool,
    ) -> Option<usize> {
        match self.total_bandwidth_limit {
            Some(0) => None,
            Some(total) => Some(total),
            None => {
                if is_gateway || hosted_mode || self.bandwidth_limit.is_some_and(|limit| limit > 0)
                {
                    None
                } else {
                    Some(DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT)
                }
            }
        }
    }

    /// Log at startup when `total-bandwidth-limit` is explicitly set to 0
    /// (unlimited, disabling [`DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT`] on peers).
    /// Call once per node.
    pub(crate) fn log_if_total_bandwidth_limit_is_zero(&self) {
        if self.total_bandwidth_limit == Some(0) {
            tracing::info!(
                "total-bandwidth-limit is 0 (unlimited): no node-wide egress cap \
                 and no per-connection share is applied, and bandwidth-limit applies \
                 if set"
            );
        }
    }

    /// The node's global bandwidth pool, when a node-wide cap applies
    /// ([`Self::effective_total_bandwidth_limit`]). Its per-connection share
    /// paces UDP (`peer_connection::paced_rate`) and QUIC
    /// (`quic::config::QuicRateLimit`) alike.
    ///
    /// Returns `None` when uncapped (gateways and hosted nodes by default,
    /// explicit `0`, or explicit per-connection `bandwidth-limit`); for live
    /// dashboard reconfiguration (#6375), `P2pConnManager::build` falls back to
    /// a dormant `GlobalBandwidthManager::new(0, ...)` whose
    /// `effective_per_connection_rate()` returns `None` while total is 0.
    pub(crate) fn global_bandwidth_manager(
        &self,
        is_gateway: bool,
        hosted_mode: bool,
    ) -> Option<std::sync::Arc<crate::transport::global_bandwidth::GlobalBandwidthManager>> {
        self.effective_total_bandwidth_limit(is_gateway, hosted_mode)
            .map(|total| {
                std::sync::Arc::new(
                    crate::transport::global_bandwidth::GlobalBandwidthManager::new(
                        total,
                        self.min_bandwidth_per_connection,
                    ),
                )
            })
    }

    /// The per-connection `bandwidth-limit` the node hands its transport
    /// (#6047): the configured value after
    /// [`effective_bandwidth_limit`](crate::transport::peer_connection::effective_bandwidth_limit),
    /// which ignores it whenever a node-wide `total-bandwidth-limit` applies
    /// ([`Self::effective_total_bandwidth_limit`]). Logs what it decided, so
    /// call it once per node.
    pub(crate) fn transport_bandwidth_limit(
        &self,
        is_gateway: bool,
        hosted_mode: bool,
    ) -> Option<usize> {
        crate::transport::peer_connection::effective_bandwidth_limit(
            self.bandwidth_limit,
            self.effective_total_bandwidth_limit(is_gateway, hosted_mode)
                .is_some(),
        )
    }

    /// The QUIC endpoint settings when `transport-quic` turns QUIC on, or
    /// `None` when it reads as off: set to `off`, unset on a platform whose
    /// default is off, or a value this binary does not know (which logs a
    /// warning). Reads the node's memory limit, since the
    /// endpoint's flow-control windows are sized from it.
    #[cfg(test)]
    pub(crate) fn quic_settings(&self) -> Option<crate::transport::quic::QuicSettings> {
        self.quic_settings_with_memory(
            crate::wasm_runtime::read_total_ram_bytes().unwrap_or(QUIC_FALLBACK_TOTAL_RAM),
        )
    }

    /// QUIC endpoint settings sized against an explicit `memory_limit` in
    /// bytes (used by [`crate::node::NodeConfig::quic_settings`] so desktop
    /// peers cap their QUIC memory envelope without changing server behavior).
    pub(crate) fn quic_settings_with_memory(
        &self,
        memory_limit: usize,
    ) -> Option<crate::transport::quic::QuicSettings> {
        use crate::transport::quic::QuicMode;
        if !QuicMode::from_config_value(self.transport_quic.as_deref()).builds_endpoint() {
            return None;
        }
        Some(crate::transport::quic::QuicSettings {
            memory_limit,
            idle_timeout: None,
            initial_window: None,
            // The transport sets it from its bandwidth settings when it binds.
            rate_limit: Default::default(),
            hello_version: None,
            link_quality: None,
            // FloorGate's slot pool is paid for out of the QUIC buffer
            // budget (`quic::config::quic_window_budget_for`), which is in
            // the data-carrying memory bound only; the shadow bound has no
            // budget. So it runs only while the node may carry QUIC data.
            floor_gate_percent: if crate::transport::quic::upgrade::policy::may_carry_data(self) {
                self.quic_floor_gate_percent()
            } else {
                0
            },
        })
    }

    /// The most QUIC paths this node may hold at once: `quic-max-paths`,
    /// lowered to the node's connection limit ([`Self::connection_limit`]:
    /// `max-number-of-connections`, lowered for QUIC memory while the node may
    /// carry data), which is also the value when the key is unset or cannot be
    /// parsed ([`Self::quic_max_paths_setting`]).
    ///
    /// The cap is the connection limit: a path needs a UDP session, and the
    /// node's QUIC memory is bounded per path (the fixed charge,
    /// `quic::config::QUIC_CONNECTION_CHARGE_BYTES`, plus, for a data path, the
    /// floor grant, `quic::budget::floor_grant`) and by the buffer budget its
    /// data paths' windows grow into above that (`quic::budget`). At the
    /// default the limit rarely binds: a connection has at most one path, but
    /// a permit is held from the offer, so a path still closing can briefly
    /// hold a slot.
    #[cfg(test)]
    pub(crate) fn quic_max_paths(&self) -> usize {
        self.quic_max_paths_with_memory(
            crate::wasm_runtime::read_total_ram_bytes().unwrap_or(QUIC_FALLBACK_TOTAL_RAM),
        )
    }

    /// Maximum QUIC paths sized against an explicit `memory` limit in bytes.
    pub(crate) fn quic_max_paths_with_memory(&self, memory: usize) -> usize {
        let max_connections = self.connection_limit_with_memory(memory).max;
        match self.quic_max_paths_setting() {
            QuicMaxPathsSetting::Set(limit) => limit.min(max_connections),
            QuicMaxPathsSetting::Unset | QuicMaxPathsSetting::Invalid(_) => max_connections,
        }
    }

    /// The connection limit this node runs with: `max-number-of-connections`,
    /// lowered for QUIC memory while the node may carry QUIC data
    /// ([`connection_limit_for`]). The host's memory is read as for the QUIC
    /// endpoint ([`Self::quic_settings`]). The configured value is not
    /// changed, so config.toml keeps it.
    #[cfg(test)]
    pub(crate) fn connection_limit(&self) -> ConnectionLimit {
        self.connection_limit_with_memory(
            crate::wasm_runtime::read_total_ram_bytes().unwrap_or(QUIC_FALLBACK_TOTAL_RAM),
        )
    }

    /// Connection limit on a host or profile with `memory` bytes.
    pub(crate) fn connection_limit_with_memory(&self, memory: usize) -> ConnectionLimit {
        // `quic-max-paths` 0 turns QUIC paths off, so no connection holds QUIC
        // memory. Whether QUIC actually runs (the crash-loop breaker, a failed
        // bind) is not known here; a node that turns out to run without QUIC
        // keeps the lower limit, the conservative side.
        let carries_data = crate::transport::quic::upgrade::policy::may_carry_data(self)
            && self.quic_settings_with_memory(memory).is_some()
            && !matches!(self.quic_max_paths_setting(), QuicMaxPathsSetting::Set(0));
        connection_limit_for(
            self.max_connections,
            self.min_connections,
            carries_data,
            memory,
        )
    }

    /// `quic-data-percent`, if it is set and reads as a whole number from 0 to
    /// 100. Anything else reads as unset, and the release's share applies.
    pub(crate) fn quic_data_percent(&self) -> Option<u8> {
        self.quic_data_percent
            .as_deref()
            .and_then(|raw| raw.trim().parse::<u8>().ok())
            .filter(|percent| *percent <= 100)
    }

    /// The share of QUIC connections, in percent, that run FloorGate
    /// (`quic::recycle::floor_gate`): `floor_gate::DEFAULT_ROLLOUT_PERCENT`
    /// when `quic-floor-gate-percent` is unset, the value when it reads as a
    /// whole number from 0 to 100, and 0 (off) when it is set to anything
    /// else. Someone writing `off` or `false` is turning the feature off, so
    /// an unreadable value fails toward the loss gate, never toward the
    /// experiment. The warning for it is logged once per process: this is
    /// read from several places at startup.
    pub(crate) fn quic_floor_gate_percent(&self) -> u8 {
        use crate::transport::quic::recycle::floor_gate::DEFAULT_ROLLOUT_PERCENT;
        static WARNED: AtomicBool = AtomicBool::new(false);
        match self.quic_floor_gate_percent.as_deref() {
            None => DEFAULT_ROLLOUT_PERCENT,
            Some(raw) => floor_gate_percent_from(raw, &WARNED),
        }
    }

    /// How `quic-max-paths` reads.
    pub(crate) fn quic_max_paths_setting(&self) -> QuicMaxPathsSetting<'_> {
        match self.quic_max_paths.as_deref() {
            None => QuicMaxPathsSetting::Unset,
            Some(raw) => match raw.trim().parse::<usize>() {
                Ok(limit) => QuicMaxPathsSetting::Set(limit),
                Err(_) => QuicMaxPathsSetting::Invalid(raw),
            },
        }
    }

    /// Names of the UDP-only transport settings this node was given a
    /// non-default value for (D-1 of the legacy-UDP removal).
    ///
    /// Each still takes effect today. They tune the legacy UDP data path, which
    /// a later release removes; from then on the keys are accepted and ignored,
    /// so a config file or flag written for this release keeps parsing after a
    /// rollback or an upgrade. Defaults are not reported, so a node that never
    /// set them hears nothing.
    pub fn udp_only_settings_in_use(&self) -> Vec<&'static str> {
        let mut set = Vec::new();
        if self.min_bandwidth_per_connection.is_some() {
            set.push("min-bandwidth-per-connection");
        }
        if self.streaming_threshold != default_streaming_threshold() {
            set.push("streaming-threshold");
        }
        if self.ledbat_min_ssthresh != default_ledbat_min_ssthresh() {
            set.push("ledbat-min-ssthresh");
        }
        if !self
            .congestion_control
            .eq_ignore_ascii_case(&default_congestion_control())
        {
            set.push("congestion-control");
        }
        if self.bbr_startup_rate != default_bbr_startup_rate() {
            set.push("bbr-startup-rate");
        }
        set
    }

    /// Build a `CongestionControlConfig` from the current network API configuration.
    ///
    /// This parses the `congestion_control` string to determine the algorithm
    /// and applies any algorithm-specific settings like `bbr_startup_rate`.
    pub fn build_congestion_config(&self) -> CongestionControlConfig {
        let algo = match self.congestion_control.to_lowercase().as_str() {
            "bbr" => CongestionControlAlgorithm::Bbr,
            "ledbat" => CongestionControlAlgorithm::Ledbat,
            _ => CongestionControlAlgorithm::FixedRate, // Default for production
        };

        let mut config = CongestionControlConfig::new(algo);

        // Apply BBR-specific settings
        if algo == CongestionControlAlgorithm::Bbr {
            if let Some(rate) = self.bbr_startup_rate {
                tracing::debug!("Using custom BBR startup pacing rate: {} bytes/sec", rate);
                config = config.with_startup_min_pacing_rate(rate);
            }
        }

        config
    }
}

mod port_allocation;
use port_allocation::find_available_port;

pub fn default_network_api_port() -> u16 {
    find_available_port().unwrap_or(31337) // Fallback to 31337 if we can't find a random port
}

pub(crate) fn default_event_loop_channel_capacity() -> usize {
    DEFAULT_EVENT_LOOP_CHANNEL_CAPACITY
}

fn default_transient_budget() -> usize {
    DEFAULT_TRANSIENT_BUDGET
}

fn default_transient_ttl_secs() -> u64 {
    DEFAULT_TRANSIENT_TTL_SECS
}

fn default_min_connections() -> usize {
    DEFAULT_MIN_CONNECTIONS
}

/// How the `quic-max-paths` key reads ([`NetworkApiConfig::quic_max_paths_setting`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuicMaxPathsSetting<'a> {
    Unset,
    Set(usize),
    /// Not a whole number: ignored, with a warning at startup.
    Invalid(&'a str),
}

/// Serde for a count stored as text (`quic-max-paths`). Any TOML value is
/// accepted, so a value this binary cannot parse does not stop `config.toml`
/// from loading. An integer or string is stored as written and written back
/// the same way; a bool or float is stored as its text and written back as a
/// string; an array, table or datetime (which TOML hands over as a table) is
/// stored as [`NOT_A_SCALAR`].
mod lenient_count {
    use std::fmt;

    use serde::de::{self, IgnoredAny, MapAccess, SeqAccess, Visitor};
    use serde::{Deserializer, Serializer};

    /// Stored for an array or table, which has no text form to keep.
    const NOT_A_SCALAR: &str = "<not a number>";

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<String>, D::Error> {
        struct Any;
        impl<'de> Visitor<'de> for Any {
            type Value = Option<String>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a whole number")
            }
            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
                Ok(Some(v.to_string()))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(Some(v.to_string()))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(Some(v.to_string()))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Ok(Some(v.to_string()))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(Some(v.to_string()))
            }
            fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
                d.deserialize_any(self)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(Some(NOT_A_SCALAR.to_string()))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(Some(NOT_A_SCALAR.to_string()))
            }
        }
        deserializer.deserialize_any(Any)
    }

    pub(super) fn serialize<S: Serializer>(
        value: &Option<String>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value.as_deref() {
            None => serializer.serialize_none(),
            // i64, not u64: TOML integers are signed, so a larger value is
            // kept as text.
            Some(raw) => match raw.trim().parse::<i64>() {
                Ok(count) => serializer.serialize_i64(count),
                Err(_) => serializer.serialize_str(raw),
            },
        }
    }
}

fn default_max_connections() -> usize {
    DEFAULT_MAX_CONNECTIONS
}

/// The connection limit a node runs with, and whether it was lowered for QUIC
/// memory ([`connection_limit_for`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ConnectionLimit {
    /// The most connections the ring keeps.
    pub max: usize,
    /// `max-number-of-connections` as configured, when `max` is lower.
    pub lowered_from: Option<usize>,
    /// The memory the cap was computed for.
    pub memory: usize,
    /// The QUIC connection cap at that memory, while the node may carry QUIC
    /// data; `None` without data, where no cap applies.
    pub cap: Option<usize>,
}

impl ConnectionLimit {
    /// Whether the limit is above the QUIC connection cap while the node may
    /// carry data: min-number-of-connections held it there, so QUIC may use
    /// more than an eighth of memory. Logged at WARN whether or not anything
    /// was lowered.
    pub(crate) fn above_cap(&self) -> bool {
        self.cap.is_some_and(|cap| self.max > cap)
    }

    /// Log a lowered limit once, at startup. The configured value is the
    /// default when it matches the node's role default
    /// ([`DEFAULT_GATEWAY_MAX_CONNECTIONS`] for gateways,
    /// [`DEFAULT_MAX_CONNECTIONS`] for regular peers), which is logged at
    /// INFO; any other value was set by the operator and is a WARN.
    pub(crate) fn log(&self, is_gateway: bool, profile: MemoryProfile) {
        let Some(cap) = self.cap else {
            return;
        };
        let memory_mib = self.memory / (1024 * 1024);
        let scope = if profile == MemoryProfile::Desktop
            && self.memory == DESKTOP_QUIC_MEMORY_LIMIT_BYTES
        {
            "under the desktop memory profile"
        } else {
            "on this host"
        };
        let role_default = if is_gateway {
            DEFAULT_GATEWAY_MAX_CONNECTIONS
        } else {
            DEFAULT_MAX_CONNECTIONS
        };
        match self.lowered_from {
            Some(configured) if configured == role_default => tracing::info!(
                max_connections = self.max,
                memory_mib,
                memory_profile = ?profile,
                "Connection limit lowered from {configured} (the default value) to {} for \
                 QUIC memory {scope}",
                self.max
            ),
            Some(configured) => tracing::warn!(
                max_connections = self.max,
                configured,
                quic_connection_cap = cap,
                memory_mib,
                memory_profile = ?profile,
                "max-number-of-connections {configured} is more than QUIC's memory fits \
                 {scope} ({memory_mib} MiB); running with {}",
                self.max
            ),
            None => {}
        }
        // Whether or not anything was lowered: min-number-of-connections can
        // hold the limit above the cap.
        if self.above_cap() {
            tracing::warn!(
                max_connections = self.max,
                quic_connection_cap = cap,
                memory_mib,
                memory_profile = ?profile,
                "min-number-of-connections keeps the limit above what QUIC's memory fits \
                 {scope}; QUIC may use more than an eighth of that limit ({memory_mib} MiB)"
            );
        }
    }
}

/// The connection limit for a node configured with `max_connections` and
/// `min_connections` on a host with `memory` bytes. While the node may carry
/// QUIC data (`carries_data`), a limit above the QUIC connection cap
/// (`quic::config::quic_connection_cap`) is lowered to it, but never below
/// `min_connections`: a host too small for that many runs over the eighth of
/// its memory QUIC is sized for. Otherwise the configured limit stands: a
/// shadow path carries no data and costs only the fixed charge.
pub(crate) fn connection_limit_for(
    max_connections: usize,
    min_connections: usize,
    carries_data: bool,
    memory: usize,
) -> ConnectionLimit {
    if !carries_data {
        return ConnectionLimit {
            max: max_connections,
            lowered_from: None,
            memory,
            cap: None,
        };
    }
    let cap = crate::transport::quic::config::quic_connection_cap(memory);
    let max = if max_connections <= cap {
        max_connections
    } else {
        cap.max(min_connections).min(max_connections)
    };
    ConnectionLimit {
        max,
        lowered_from: (max < max_connections).then_some(max_connections),
        memory,
        cap: Some(cap),
    }
}

/// Default streaming threshold: 64KB
fn default_streaming_threshold() -> usize {
    64 * 1024
}

/// Default minimum ssthresh for LEDBAT timeout recovery.
///
/// Returns `Some(100KB)` - suitable for intercontinental connections where
/// repeated timeouts could otherwise cause ssthresh to collapse to ~5KB.
///
/// See: docs/architecture/transport/configuration/bandwidth-configuration.md
fn default_ledbat_min_ssthresh() -> Option<usize> {
    Some(100 * 1024) // 100KB floor
}

/// Default congestion control algorithm.
///
/// Returns "fixedrate" - the most stable option for production.
fn default_congestion_control() -> String {
    "fixedrate".to_string()
}

/// Default BBR startup pacing rate.
///
/// Returns None to use the BBR default (25 MB/s).
fn default_bbr_startup_rate() -> Option<u64> {
    None
}

#[derive(clap::Parser, Debug, Default, Clone, Serialize, Deserialize)]
pub struct WebsocketApiArgs {
    /// Address to bind for the local HTTP/WebSocket client API.
    ///
    /// Defaults to loopback (`::1`, plus a `127.0.0.1` companion bind) in both
    /// operation modes, since running as a network peer says nothing about
    /// wanting this node's fully privileged control API reachable from other
    /// machines. Pass `::`, or a specific interface address, to serve clients on
    /// other hosts, and keep the flag in the node's invocation: a value left
    /// only in config.toml is re-derived on the next boot.
    ///
    /// In network mode `--allowed-source-cidrs` widens this bind on its own,
    /// because it is inert on a loopback socket and so can only have been set by
    /// someone expecting non-local clients. `--allowed-host` does not widen it:
    /// that is a Host-header allowlist, and it works on loopback, where a
    /// same-host reverse proxy lives. A reverse proxy on a different host needs
    /// this flag too.
    ///
    /// Security: anything that can reach this address and port can read and
    /// modify your contract state, identities and keys.
    #[arg(
        name = "ws_api_address",
        long = "ws-api-address",
        env = "FREENET_WS_API_ADDRESS"
    )]
    #[serde(rename = "ws-api-address", skip_serializing_if = "Option::is_none")]
    pub address: Option<IpAddr>,

    /// Port to expose the websocket on, default is 7509
    #[arg(long, env = "WS_API_PORT")]
    #[serde(rename = "ws-api-port", skip_serializing_if = "Option::is_none")]
    pub ws_api_port: Option<u16>,

    /// Token time-to-live in seconds (default is 86400 = 24 hours)
    #[arg(long, env = "TOKEN_TTL_SECONDS")]
    #[serde(rename = "token-ttl-seconds", skip_serializing_if = "Option::is_none")]
    pub token_ttl_seconds: Option<u64>,

    /// Token cleanup interval in seconds (default is 300 = 5 minutes)
    #[arg(long, env = "TOKEN_CLEANUP_INTERVAL_SECONDS")]
    #[serde(
        rename = "token-cleanup-interval-seconds",
        skip_serializing_if = "Option::is_none"
    )]
    pub token_cleanup_interval_seconds: Option<u64>,

    /// Additional hostname(s) to accept in the Host header for the local
    /// HTTP/WebSocket API (including the delegate permission-prompt
    /// endpoints `/permission/pending`, `/permission/events`,
    /// `/permission/events/ws`, and
    /// `/permission/{nonce}/respond`).
    /// Use when accessing the node via a custom domain (e.g., through a reverse proxy),
    /// or through a forwarder that keeps the original `Host`. On a loopback bind that
    /// includes the machine's own LAN address.
    /// Can be specified multiple times. If omitted, only localhost, the machine's
    /// hostname and the bound IP are accepted, plus the machine's IPs on a bind
    /// reachable at them.
    #[arg(long, env = "FREENET_ALLOWED_HOST")]
    #[serde(rename = "allowed-host", skip_serializing_if = "Option::is_none")]
    pub allowed_host: Option<Vec<String>>,

    /// Additional source IP ranges, in CIDR notation, allowed to reach the
    /// local HTTP/WebSocket API.
    ///
    /// This flag does two things, and the first is easy to miss:
    ///
    /// 1. Without `--ws-api-address`, in network mode, it binds the API to all
    ///    interfaces. The source filter it relaxes never runs on a loopback
    ///    socket, so the flag would otherwise do nothing.
    /// 2. It then accepts the ranges named here on top of loopback and all of
    ///    RFC1918 and IPv6 ULA, which are always accepted. It never narrows
    ///    access: this is not an "only these sources" allowlist.
    ///
    /// So `--allowed-source-cidrs 100.64.0.0/10` on its own means: listen on
    /// every interface, accept your entire local network, and accept that range
    /// as well. Pass `--ws-api-address` too to keep the bind under your control.
    ///
    /// Security: only add ranges you fully control. CGNAT space such as
    /// `100.64.0.0/10` is shared between subscribers of some ISPs (Starlink,
    /// T-Mobile, many cable carriers) and is safe only on an overlay network
    /// such as Tailscale or WireGuard. Anything that can reach the API port can
    /// access your contract state, keys, and client API.
    #[arg(
        long = "allowed-source-cidrs",
        env = "FREENET_ALLOWED_SOURCE_CIDRS",
        value_delimiter = ','
    )]
    #[serde(
        rename = "allowed-source-cidrs",
        skip_serializing_if = "Option::is_none"
    )]
    pub allowed_source_cidrs: Option<Vec<String>>,

    /// Opt in to hosted mode, off by default: honor the durable `userToken`
    /// query parameter on the WebSocket upgrade and give each token its own
    /// delegate-secret namespace. Turn it on only for a node you intend to
    /// operate as a shared public proxy for untrusted users.
    ///
    /// While it is off, `userToken` is ignored and every connection is
    /// single-user.
    ///
    /// Even with hosted mode on, a `userToken` is honored only on a loopback
    /// connection carrying `X-Forwarded-Proto: https`, which means a
    /// TLS-terminating reverse proxy on the same host. The loopback source shows
    /// the proxy-to-node hop is local, and the `https` header is the TLS
    /// terminator's evidence that the browser-to-proxy hop used TLS. Two cases
    /// are refused with a `403`: any non-loopback source, whatever headers it
    /// sends, and a loopback source without `X-Forwarded-Proto: https`, so a
    /// plaintext loopback connection is refused too.
    ///
    /// The `Host` header plays no part in that decision, so `--allowed-host`
    /// cannot make a token acceptable. It still governs which origins the node
    /// accepts requests from, so it remains relevant to a hosted node's attack
    /// surface.
    ///
    /// Required proxy configuration: run a TLS-terminating reverse proxy on the
    /// same host, connecting to the node over loopback. The proxy has to set
    /// `X-Forwarded-Proto` itself to the real browser-facing scheme, and strip
    /// any `X-Forwarded-*` headers the client sent, so that a client cannot
    /// forge the TLS attestation. Caddy does both by default. nginx forwards
    /// unknown client headers through by default, so it needs
    /// `proxy_set_header X-Forwarded-Proto $scheme;`, which both sets the header
    /// and stops the client's own copy being passed through. A literal `https`
    /// works there too if the server block is HTTPS-only.
    ///
    /// Known limitation: the node cannot tell an `X-Forwarded-Proto` the proxy
    /// set from one it passed through. A proxy misconfigured to forward a
    /// client-supplied `X-Forwarded-Proto: https` over a plaintext listener
    /// would let a client spoof it and use a token over cleartext. Configuring
    /// the proxy correctly is the operator's responsibility.
    ///
    /// Testing hosted mode locally needs the same setup, or the header sent by
    /// hand (`curl -H 'X-Forwarded-Proto: https'` from loopback). A TLS
    /// terminator on a different host, such as a remote load balancer, is not
    /// supported, because its source address is not loopback.
    ///
    /// Works as a bare flag: `--hosted-mode` turns it on, `--hosted-mode=false`
    /// turns it off, and leaving it out keeps whatever the config file or
    /// environment set.
    // Internal (P2 of #4381, refuse-plaintext-token): `Host` is not consulted
    // because a proxy can rewrite it (nginx's default rewrites it to the
    // upstream `127.0.0.1:7509`), so it cannot grant trust; only the
    // `X-Forwarded-Proto` header can.
    //
    // Kept as `Option<bool>` rather than a `bool` with `default_value` so
    // config-file and env layering can leave it unset (`None`) and the CLI only
    // overrides when actually present. `None` resolves to `false` in `build`.
    #[arg(
        long = "hosted-mode",
        env = "FREENET_HOSTED_MODE",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    #[serde(rename = "hosted-mode", skip_serializing_if = "Option::is_none")]
    pub hosted_mode: Option<bool>,

    /// Sustained per-user operation rate limit, in requests per second, for
    /// hosted mode. Limits how fast one hosted user (one `userToken`) can issue
    /// contract operations (GET, PUT, UPDATE, SUBSCRIBE), so a single visitor
    /// cannot flood the node's executor and network. Requests over the rate are
    /// refused at the WebSocket boundary and the client retries. Default: 10.
    /// Use `0` to disable. Ignored outside hosted mode.
    // Internal: #4561, P5 of #4381.
    #[arg(long = "per-user-op-rate-limit", env = "PER_USER_OP_RATE_LIMIT")]
    pub per_user_op_rate_limit: Option<u64>,

    /// Per-user operation burst capacity for hosted mode: how many operations an
    /// idle user can issue back to back before being throttled to
    /// `--per-user-op-rate-limit`. Default: 500. Only meaningful when operation
    /// rate limiting is on.
    // Internal: #4561.
    #[arg(long = "per-user-op-burst", env = "PER_USER_OP_BURST")]
    pub per_user_op_burst: Option<u64>,

    /// Minimum seconds between hosted-export downloads, per user. The export
    /// endpoint enumerates and re-encrypts every secret in the user's scope, so
    /// it is far more expensive than a single operation and gets its own,
    /// tighter limit. A request inside this window returns HTTP 429.
    /// Default: 10. Use `0` to disable. Hosted mode only.
    // Internal: #4561.
    #[arg(
        long = "per-user-export-min-interval-secs",
        env = "PER_USER_EXPORT_MIN_INTERVAL_SECS"
    )]
    pub per_user_export_min_interval_secs: Option<u64>,

    /// Maximum number of hosted users active at once (distinct users with an
    /// open client-API connection). Past it, new visitors get a small "busy"
    /// page (HTTP 503 with Retry-After) that links to installing Freenet and
    /// to the same app on the visitor's own peer, while users already
    /// connected keep working, and connections are admitted up to a quarter
    /// more (at least one) so visitors already shown the app can connect.
    /// One client address may hold at most a twentieth of it (at least 4);
    /// behind a reverse proxy the address comes from the X-Freenet-Client-IP
    /// header, which the proxy must set.
    /// Default: 0 (no limit). Hosted mode only.
    // Internal: #5773.
    #[arg(long = "hosted-max-active-users", env = "HOSTED_MAX_ACTIVE_USERS")]
    pub hosted_max_active_users: Option<u64>,

    /// Serve custom domains: hostnames whose `_freenet.<host>` TXT record
    /// names a web contract (`contract=<id>`) and whose addresses overlap a
    /// target's. The first target is also the public origin used for links
    /// to other contracts (`https://<first target>`). Repeatable. Empty (the
    /// default) turns the feature off entirely.
    #[arg(long = "custom-domain-target", env = "FREENET_CUSTOM_DOMAIN_TARGET")]
    #[serde(
        rename = "custom-domain-targets",
        skip_serializing_if = "Option::is_none"
    )]
    pub custom_domain_targets: Option<Vec<String>>,

    /// Hosted mode only: the origin (`https://host[:port]`) whose browser
    /// storage holds the access keys of existing users, such as
    /// `https://try.freenet.org`. It serves `/v1/hosted/handoff`, which hands
    /// a user's key to a page on one of `identity-handoff-origins` so the
    /// user keeps their data when the service moves to another hostname of
    /// this node. Must be set together with `identity-handoff-origins`; unset
    /// (the default) turns the handoff off.
    #[arg(
        long = "identity-handoff-source",
        env = "FREENET_IDENTITY_HANDOFF_SOURCE"
    )]
    #[serde(
        rename = "identity-handoff-source",
        skip_serializing_if = "Option::is_none"
    )]
    pub identity_handoff_source: Option<String>,

    /// Hosted mode only: origins (`https://host[:port]`) allowed to receive a
    /// user's access key from `identity-handoff-source`. Each must be a
    /// hostname this node serves under the operator's control. Never list a
    /// custom domain someone else owns: the key unlocks every app's data for
    /// that user. Repeatable. The environment variable takes one origin; list
    /// several with the flag or the config file. Empty (the default) turns
    /// the handoff off.
    #[arg(
        long = "identity-handoff-origin",
        env = "FREENET_IDENTITY_HANDOFF_ORIGIN"
    )]
    #[serde(
        rename = "identity-handoff-origins",
        skip_serializing_if = "Option::is_none"
    )]
    pub identity_handoff_origins: Option<Vec<String>>,
}

/// Default telemetry endpoint (telemetry.freenet.org OTLP collector).
/// Using domain name for resilience to IP changes. Deliberately the
/// telemetry role name, not a gateway name (gw1/gw2.freenet.org) — coupling
/// this to a gateway's name would drag the telemetry default along with any
/// future gateway host move.
///
/// NOTE: binaries released before this change have plain-HTTP `:4318` defaults
/// (`http://telemetry.freenet.org:4318` and earlier `http://nova.locut.us:4318`)
/// baked in and will keep sending there as long as they run. Both DNS and
/// plain-HTTP `:4318` ingest must stay open indefinitely.
pub const DEFAULT_TELEMETRY_ENDPOINT: &str = "https://telemetry.freenet.org";

/// The plain-HTTP endpoint `DEFAULT_TELEMETRY_ENDPOINT` used before the HTTPS
/// switch (#6516). Treated as stale in pre-`PRESENCE_CONFIG_FORMAT` files.
pub const LEGACY_HTTP_TELEMETRY_ENDPOINT: &str = "http://telemetry.freenet.org:4318";

/// The endpoint `DEFAULT_TELEMETRY_ENDPOINT` used before 2026-09.
///
/// `build()` PERSISTS the resolved telemetry endpoint into `config.toml`, and
/// the file value is merged back on every start — so without this sentinel an
/// existing node keeps the old endpoint forever, even after auto-updating, and
/// the change would reach FRESH INSTALLS ONLY. Same failure mode and same
/// remedy as `LEGACY_FLAT_HOSTING_BUDGET_BYTES` above.
///
/// A FILE value equal to this exact string is treated as auto-derived rather
/// than an operator choice, so it re-derives to the current default. An
/// explicit `--telemetry-endpoint` or env var is parsed into `self` BEFORE the
/// file merge and still wins, including if an operator genuinely wants this
/// value.
pub const LEGACY_TELEMETRY_ENDPOINT: &str = "http://nova.locut.us:4318";

#[derive(clap::Parser, Debug, Clone, Default, Serialize, Deserialize)]
pub struct TelemetryArgs {
    /// Send node telemetry to Freenet's public dashboard (https://telemetry.freenet.org).
    /// Off by default.
    ///
    /// When enabled, this node sends its public IP address and port, public key,
    /// peer connections, contract keys, OS/architecture, version, and operation
    /// timings over HTTPS. Contract content is never sent.
    ///
    /// `--telemetry-enabled` alone turns it on; `--telemetry-enabled=false`
    /// turns it off. Leaving it out keeps what `FREENET_TELEMETRY_ENABLED` or
    /// `config.toml` set. Turning it off here or in the environment is saved to
    /// `config.toml`. Turning it on here or in the environment never replaces
    /// `telemetry-enabled = false` saved in `config.toml`, which applies again
    /// on the next start without it.
    // `Option` with no `default_value`, like `otel-telemetry-enabled`: with a
    // default, "not given" and "given as the default" are indistinguishable
    // after parsing, so the file could only ever move the value AWAY from the
    // default and an explicit CLI/env choice of the default lost to the file.
    // `None` resolves to `default_telemetry_enabled()` in `build()`.
    //
    // `require_equals` (unlike the otel flag): the flag took no value before,
    // so `--telemetry-enabled local` must keep reading `local` as the mode
    // rather than failing to parse it as this flag's value.
    #[arg(
        id = "telemetry_enabled",
        long = "telemetry-enabled",
        env = "FREENET_TELEMETRY_ENABLED",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        action = clap::ArgAction::Set
    )]
    #[serde(
        rename = "telemetry-enabled",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub enabled: Option<bool>,

    /// Telemetry endpoint URL (OTLP/HTTP format)
    #[arg(long = "telemetry-endpoint", env = "FREENET_TELEMETRY_ENDPOINT")]
    #[serde(rename = "telemetry-endpoint", skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Interval in seconds for emitting transport layer metric snapshots.
    /// Set to 0 to disable transport snapshots. Default: 30 seconds.
    /// Other values are clamped to 10 seconds .. 1 day (86400).
    #[arg(
        long = "transport-snapshot-interval-secs",
        env = "FREENET_TRANSPORT_SNAPSHOT_INTERVAL_SECS"
    )]
    #[serde(
        rename = "transport-snapshot-interval-secs",
        skip_serializing_if = "Option::is_none"
    )]
    pub transport_snapshot_interval_secs: Option<u64>,

    /// Send a reference ping once a second: a UDP DNS query to a fixed external
    /// target (1.1.1.1:53 by default) whose round-trip time is recorded next to
    /// the per-peer overlay RTT, so overlay queueing can be told apart from
    /// local uplink contention. Off by default; production gateways turn it on.
    // Internal (Phase 1.5 of #4074): stays off on developer machines and in
    // integration tests so CI does not fire DNS traffic.
    #[arg(
        long = "reference-ping-enabled",
        env = "FREENET_REFERENCE_PING_ENABLED",
        default_value = "false"
    )]
    #[serde(
        rename = "reference-ping-enabled",
        default = "default_reference_ping_enabled"
    )]
    pub reference_ping_enabled: bool,

    /// Report interface transmit totals once a second by reading
    /// `/proc/net/dev` on Linux, along with how much of that traffic is not
    /// Freenet's own, so uplink saturation can be attributed to Freenet or to
    /// the operator's other traffic. Best-effort, and off by default;
    /// production gateways turn it on.
    // Internal (Phase 1.6 of #4074): emits aggregate tx bytes and the derived
    // `op = total - freenet_own`. Like reference-ping, it stays off on
    // developer machines and in tests.
    #[arg(
        long = "iface-tx-enabled",
        env = "FREENET_IFACE_TX_ENABLED",
        default_value = "false"
    )]
    #[serde(rename = "iface-tx-enabled", default = "default_iface_tx_enabled")]
    pub iface_tx_enabled: bool,
}

/// The `telemetry-enabled` config.toml key.
const TELEMETRY_ENABLED_KEY: &str = "telemetry-enabled";
/// The `telemetry-prompted` config.toml key (records that the user answered or
/// dismissed the one-time telemetry opt-in prompt).
const TELEMETRY_PROMPTED_KEY: &str = "telemetry-prompted";

/// Whether central telemetry is on when nothing chose. Also the serde default
/// of [`TelemetryConfig::enabled`]. Opt-in (off by default, #6516).
fn default_telemetry_enabled() -> bool {
    false
}

/// The `telemetry-enabled` a node runs with: the CLI or environment value
/// (`chosen`, already ordered by clap), then the file's (`file`, `None` when
/// the file does not set it or it read as unset), then `default`.
///
/// Takes the default as an argument so the precedence can be tested under a
/// default other than today's.
fn resolve_telemetry_enabled(chosen: Option<bool>, file: Option<bool>, default: bool) -> bool {
    chosen.or(file).unwrap_or(default)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryConfig {
    /// Whether telemetry reporting is enabled
    #[serde(default = "default_telemetry_enabled", rename = "telemetry-enabled")]
    pub enabled: bool,

    /// Telemetry endpoint URL
    #[serde(default = "default_telemetry_endpoint", rename = "telemetry-endpoint")]
    pub endpoint: String,

    /// Interval in seconds for emitting transport layer metric snapshots.
    /// Set to 0 to disable transport snapshots.
    /// Default: 30 seconds. Other values are clamped to 10 seconds .. 1 day
    /// (86400).
    #[serde(
        default = "default_transport_snapshot_interval_secs",
        rename = "transport-snapshot-interval-secs"
    )]
    pub transport_snapshot_interval_secs: u64,

    /// Whether this is a test environment (detected via --id flag).
    /// When true, telemetry is disabled to avoid flooding the collector with test data.
    #[serde(skip)]
    pub is_test_environment: bool,

    /// Enable the Phase 1.5 reference-ping shadow probe (#4074).
    /// Opt-in: defaults to false; production gateway configs set
    /// this to true. See `TelemetryArgs::reference_ping_enabled`.
    #[serde(
        default = "default_reference_ping_enabled",
        rename = "reference-ping-enabled"
    )]
    pub reference_ping_enabled: bool,

    /// Enable the Phase 1.6 OS-interface-tx shadow probe (#4074).
    /// Opt-in: defaults to false; production gateway configs set this to
    /// true. See `TelemetryArgs::iface_tx_enabled`.
    #[serde(default = "default_iface_tx_enabled", rename = "iface-tx-enabled")]
    pub iface_tx_enabled: bool,

    /// Whether the user has already answered or dismissed the one-time
    /// telemetry prompt (in the installer or node dashboard).
    #[serde(default, rename = "telemetry-prompted")]
    pub prompted: bool,

    /// Persisted `telemetry-enabled` value written to `config.toml` (may
    /// differ from `enabled` when a one-off CLI flag or env var overrides
    /// a saved opt-out).
    #[serde(skip)]
    pub saved_enabled: bool,

    /// Whether a CLI flag or `FREENET_TELEMETRY_ENABLED` env var was
    /// supplied for this run.
    #[serde(skip)]
    pub overridden_by_cli_or_env: bool,
}

fn default_transport_snapshot_interval_secs() -> u64 {
    30
}

fn default_telemetry_endpoint() -> String {
    DEFAULT_TELEMETRY_ENDPOINT.to_string()
}

fn default_reference_ping_enabled() -> bool {
    false
}

fn default_iface_tx_enabled() -> bool {
    false
}

/// How the OTel exporter authenticates to the collector.
///
/// `freenet` sends a per-request `Authorization: Bearer
/// freenet/<pubkey>/<audience>/<timestamp>/<signature>` token — an XEdDSA
/// signature over the preceding fields, signed with the node's x25519
/// transport secret — see `tracing::otel::bearer_token`. Future methods get
/// new variants.
///
/// `disabled` is the DEFAULT and sends no `Authorization` header: pointing the
/// exporter at your own collector must not ship a signed assertion of this
/// node's identity somewhere it was never asked to. Operators exporting to a
/// collector that verifies freenet tokens opt in explicitly; anyone else
/// carries their own auth in `OTEL_EXPORTER_OTLP_HEADERS`, which the exporter
/// never overwrites.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum OtelAuthMode {
    Freenet,
    #[default]
    Disabled,
}

/// How a node bounds the CPU time and memory of compiling contract code.
///
/// `enforce` is the DEFAULT: contract code is compiled in a bounded worker
/// process first, and code the check refuses is refused. `dry-run` runs the
/// bounded compile check beside every compile and records what it would have
/// decided, without changing any outcome. `off` compiles without the check.
/// Linux only; other platforms behave as `off`.
///
/// `enforce` needs a service memory limit of at least about 2.35 to 2.78 GiB,
/// depending on active compile threads (~2.49 GiB on standard 2-core service
/// units), or none.
/// Under a smaller limit the startup probe marks isolation degraded and the
/// node compiles without the check (see `wasm_runtime::engine::compile_worker`).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
#[clap(rename_all = "kebab-case")]
pub enum CompileIsolationMode {
    Off,
    DryRun,
    #[default]
    Enforce,
}

/// CLI/file args for the OpenTelemetry SDK metrics exporter.
///
/// Strictly independent of [`TelemetryArgs`]: no shared field, no shared
/// default, no fallback in either direction.
#[derive(clap::Parser, Debug, Clone, Default, Serialize, Deserialize)]
pub struct OtelArgs {
    /// Enable the OpenTelemetry SDK metrics exporter. Independent of
    /// `telemetry-enabled`; enabling or disabling one has no effect on the
    /// other.
    ///
    /// `num_args`/`default_missing_value` rather than a bare flag: a bare
    /// (`SetTrue`) flag takes no value on the command line, so
    /// `--otel-telemetry-enabled=false` would be a parse error. This form
    /// accepts `--otel-telemetry-enabled`, `--otel-telemetry-enabled=false`,
    /// and `FREENET_OTEL_TELEMETRY_ENABLED=true|false`.
    ///
    /// `Option` and NO `default_value`, unlike the sibling telemetry flags:
    /// with a default, "unset" and "explicitly false" are indistinguishable
    /// after parsing, so `build()` cannot let `--otel-telemetry-enabled=false`
    /// override a `config.toml` that says true — i.e. the off switch would not
    /// work. `None` means "not given"; `build()` resolves it to `false`.
    #[arg(
        id = "otel_telemetry_enabled",
        long = "otel-telemetry-enabled",
        env = "FREENET_OTEL_TELEMETRY_ENABLED",
        num_args = 0..=1,
        default_missing_value = "true",
        action = clap::ArgAction::Set
    )]
    #[serde(
        rename = "otel-telemetry-enabled",
        skip_serializing_if = "Option::is_none"
    )]
    pub enabled: Option<bool>,

    /// OTLP/HTTP collector base URL (e.g. `http://collector:4318`).
    ///
    /// No clap `env =` binding on purpose. The standard
    /// `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`
    /// variables must take priority over this file-level value, and binding
    /// them here would merge them into the config layer and invert that
    /// precedence. They are resolved in `tracing::otel` instead.
    #[arg(id = "otel_endpoint", long = "otel-endpoint")]
    #[serde(rename = "otel-endpoint", skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Collector authentication method. `Option` so `build()` can tell "not
    /// given on the CLI" from an explicit choice and merge the config-file
    /// value; resolves to [`OtelAuthMode::default`] (`disabled`) when neither
    /// sets it.
    #[arg(id = "otel_auth_mode", long = "otel-auth-mode", value_enum)]
    #[serde(rename = "otel-auth-mode", skip_serializing_if = "Option::is_none")]
    pub auth_mode: Option<OtelAuthMode>,
}

/// Resolved configuration for the OpenTelemetry SDK metrics exporter.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OtelConfig {
    /// Whether the SDK metrics exporter is enabled.
    #[serde(default, rename = "otel-telemetry-enabled")]
    pub enabled: bool,

    /// Operator-configured OTLP/HTTP collector base URL, if any. `None` means
    /// "let the SDK resolve it" — see `tracing::otel::resolve_metrics_endpoint`.
    #[serde(
        default,
        rename = "otel-endpoint",
        skip_serializing_if = "Option::is_none"
    )]
    pub endpoint: Option<String>,

    /// Collector authentication method.
    #[serde(default, rename = "otel-auth-mode")]
    pub auth_mode: OtelAuthMode,

    /// Whether this is a test environment (detected via `--id`). Mirrors
    /// [`TelemetryConfig::is_test_environment`]; suppresses export so test
    /// networks can't ship data to a collector.
    #[serde(skip)]
    pub is_test_environment: bool,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            enabled: default_telemetry_enabled(),
            endpoint: DEFAULT_TELEMETRY_ENDPOINT.to_string(),
            transport_snapshot_interval_secs: default_transport_snapshot_interval_secs(),
            is_test_environment: false,
            reference_ping_enabled: false,
            iface_tx_enabled: false,
            prompted: false,
            saved_enabled: default_telemetry_enabled(),
            overridden_by_cli_or_env: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebsocketApiConfig {
    /// Address to bind to
    /// The serde fallback is LOOPBACK, matching `resolve_ws_api_address`: a
    /// `WebsocketApiConfig` deserialized outside `ConfigArgs::build()` must not
    /// land on a wildcard listener just because the key was absent
    /// (GHSA-824h-7x5x-wfmf). Inside `build()` either value is re-derived
    /// anyway — both are `is_auto_derivable_ws_api_address`.
    #[serde(default = "default_local_address", rename = "ws-api-address")]
    pub address: IpAddr,

    /// Port to expose api on
    #[serde(default = "default_ws_api_port", rename = "ws-api-port")]
    pub port: u16,

    /// Token time-to-live in seconds
    #[serde(default = "default_token_ttl_seconds", rename = "token-ttl-seconds")]
    pub token_ttl_seconds: u64,

    /// Token cleanup interval in seconds
    #[serde(
        default = "default_token_cleanup_interval_seconds",
        rename = "token-cleanup-interval-seconds"
    )]
    pub token_cleanup_interval_seconds: u64,

    /// Additional hostnames allowed in the Host header for WebSocket connections.
    /// Empty means only auto-detected hosts are allowed: the loopback names, the bound
    /// IP, and (for a non-loopback bind only) the machine hostname and its IPs.
    #[serde(default, rename = "allowed-host")]
    pub allowed_hosts: Vec<String>,

    /// Additional source IP ranges (CIDR) permitted to reach the API.
    /// Stored as parsed `IpNet` so config errors surface at startup.
    /// Empty means only loopback + RFC1918 / IPv6 ULA are accepted.
    #[serde(default, rename = "allowed-source-cidrs")]
    pub allowed_source_cidrs: Vec<ipnet::IpNet>,

    /// Opt-in hosted mode (P2 of #4381). When `true`, a WebSocket connection
    /// that presents a durable per-user token (the `userToken` query parameter)
    /// gets a per-user delegate-secret namespace derived from that token; when
    /// `false` (the default), the `userToken` parameter is ignored entirely and
    /// every connection is single-user — byte-for-byte the pre-#4381 behavior.
    /// A hosted node serves its client API only to a connection that presents a
    /// user token.
    ///
    /// The flag also governs the rest of hosted mode:
    /// - the permission routes require a user token, show each user only their
    ///   own prompts, and the permission routes a hosted node does not serve
    ///   are refused;
    /// - imports into the node-local secret scope are refused;
    /// - the node sends no contract notifications to delegates;
    /// - the executor refuses a delegate run that has no user.
    ///
    /// With the flag off none of these apply.
    #[serde(default, rename = "hosted-mode")]
    pub hosted_mode: bool,

    /// Sustained per-user operation rate limit (requests/second) for hosted
    /// mode (#4561, P5 of #4381). Bounds how fast a single hosted user can
    /// issue contract operations so one visitor cannot flood the node. `0`
    /// disables op rate limiting. No effect outside hosted mode. Default 10.
    #[serde(
        default = "default_per_user_op_rate_limit",
        rename = "per-user-op-rate-limit"
    )]
    pub per_user_op_rate_limit: u64,

    /// Per-user operation burst capacity for hosted mode (#4561). Max ops a
    /// previously-idle user may issue back-to-back before being throttled to
    /// the sustained rate. Default 500.
    #[serde(default = "default_per_user_op_burst", rename = "per-user-op-burst")]
    pub per_user_op_burst: u64,

    /// Minimum seconds between hosted-export downloads per user (#4561). Export
    /// is expensive, so it gets a separate tighter limit; a request inside this
    /// window returns HTTP 429. `0` disables export rate limiting. Default 10.
    #[serde(
        default = "default_per_user_export_min_interval_secs",
        rename = "per-user-export-min-interval-secs"
    )]
    pub per_user_export_min_interval_secs: u64,

    /// Maximum concurrently active hosted users (#5773). Past it, new visitors
    /// are served the busy page instead of the shell. `0` disables the cap.
    /// No effect outside hosted mode. Default 0.
    #[serde(
        default = "default_hosted_max_active_users",
        rename = "hosted-max-active-users"
    )]
    pub hosted_max_active_users: u64,

    /// Hostnames that custom domains must point at (see
    /// `server::custom_domains`). Empty means custom domains are off.
    #[serde(default, rename = "custom-domain-targets")]
    pub custom_domain_targets: Vec<String>,

    /// The origin whose stored access keys may be handed to
    /// `identity_handoff_origins` (see `server::identity_handoff`). `None`
    /// means the handoff is off.
    #[serde(
        default,
        rename = "identity-handoff-source",
        skip_serializing_if = "Option::is_none"
    )]
    pub identity_handoff_source: Option<String>,

    /// Origins allowed to receive an access key from
    /// `identity_handoff_source`. Empty means the handoff is off.
    #[serde(default, rename = "identity-handoff-origins")]
    pub identity_handoff_origins: Vec<String>,

    /// Resolved secrets directory for this node. RUNTIME-ONLY, NOT persisted
    /// (`#[serde(skip)]`, like `TelemetryConfig::is_test_environment`): it is
    /// derived from the full `Config` in `build()` (`config.secrets_dir()`), so
    /// serializing/round-tripping a `WebsocketApiConfig` standalone leaves it
    /// empty and `build()` repopulates it.
    ///
    /// The WS serve layer injects it as an `Extension` so the per-user
    /// last-activity marker (#4561, P5 of #4381, inactive-user TTL) can be
    /// stamped at the same `<base>/users/<user_id>/.last_seen` location the
    /// reclaim sweep reads. Empty (the default on the standalone test paths)
    /// disables stamping, which is correct for non-hosted/test composition that
    /// has no secrets tree to mark.
    #[serde(skip)]
    pub secrets_dir: std::path::PathBuf,

    /// How this boot decided the client API's exposure. RUNTIME-ONLY
    /// (`#[serde(skip)]`, same reason as `secrets_dir` above): it describes a
    /// resolution, not operator-authored TOML.
    ///
    /// Populated by `ConfigArgs::build()` and reported by
    /// [`Config::log_client_api_exposure`]. It is carried rather than logged
    /// in place because `build()` runs before the tracing subscriber exists.
    #[serde(skip)]
    pub exposure: WsApiExposure,

    /// Directory holding unpacked web-contract bundles, derived in `build()`
    /// (see [`default_webapp_cache_dir`]). Runtime-only for the same reason as
    /// `secrets_dir` above: it is a resolved path, not operator-authored TOML.
    ///
    /// The HTTP layer builds its `WebappCache` from this and threads it to the
    /// web handlers. It is a config value rather than a process global on
    /// purpose — the cache is size-bounded by LRU EVICTION, so whoever owns the
    /// path owns a directory something will delete from. Two consequences:
    /// a node pointed at a temp data dir (every `#[freenet_test]` node) gets an
    /// isolated cache instead of sweeping the developer's real one, and two
    /// nodes run by the same user can be given separate caches instead of
    /// silently sharing one.
    ///
    /// # What isolation this actually guarantees
    ///
    /// Precisely: **every node built through [`ConfigArgs::build`] serves from
    /// the directory its config names, and every `#[freenet_test]` node has that
    /// config pointed at its own temp dir** (the harness assigns it; pinned by
    /// `every_node_isolates_its_webapp_cache` in `freenet-macros`). That covers
    /// production and every integration test that goes through the harness,
    /// including `tests/playwright_shell.rs`, the one test that actually fetches
    /// `/v1/contract/web/` and therefore the one that actually sweeps.
    ///
    /// It is NOT "no test can ever reach the real cache". Two standalone
    /// composition paths deliberately resolve [`default_webapp_cache_dir`]
    /// themselves, because both are real user-facing modes rather than test
    /// scaffolding:
    ///
    /// - `HttpClientApi::as_router`, the direct router-composition entry point.
    ///   Its signature is public API and takes no cache root.
    /// - `WebsocketApiConfig::default()` / `From<SocketAddr>`, the fallback for
    ///   any serving config not produced by `build()`.
    ///
    /// Leaving those resolved is the deliberate choice (see
    /// `standalone_websocket_api_config_resolves_the_real_webapp_cache_dir`):
    /// the alternative, an empty `PathBuf` matching `secrets_dir`, is benign
    /// only because *that* field's consumer reads empty as "stamping disabled".
    /// This field has no such consumer semantics, so an empty root would instead
    /// write cache entries under the process's working directory and skip the
    /// size sweep entirely (`read_dir("")` fails), i.e. trade a shared but
    /// bounded cache for an unbounded one somewhere unexpected. The residual
    /// risk is made audible instead: `WebappCache::with_root` logs the resolved
    /// root once at startup, so a composition that lands on the real user cache
    /// says so.
    ///
    /// So: a NEW test that composes a server or router directly and fetches a
    /// web contract must set this field (or use `#[freenet_test]`). Nothing
    /// stops it from not doing so, and it would then sweep the developer's real
    /// cache.
    #[serde(skip)]
    pub webapp_cache_dir: std::path::PathBuf,
}

/// Default directory for unpacked web-contract bundles.
///
/// The XDG cache dir (`~/.cache/freenet/webapp_cache` on Linux), which is where
/// this cache has always lived — deliberately unchanged, because relocating it
/// would strand every existing installation's directory with nothing left to
/// sweep it, which is the opposite of what the size bound is for.
///
/// `FREENET_WEBAPP_CACHE_DIR` overrides it. That exists for operators running
/// several nodes as one user: the cache is per-user by default but its eviction
/// guards are per-process, so pointing each node at its own directory is the
/// clean way to keep one node's sweep away from another's entries. Set but
/// EMPTY reads as unset (see `resolve_webapp_cache_dir`).
pub fn default_webapp_cache_dir() -> std::path::PathBuf {
    resolve_webapp_cache_dir(std::env::var_os(WEBAPP_CACHE_DIR_ENV))
}

/// Operator override for [`default_webapp_cache_dir`].
const WEBAPP_CACHE_DIR_ENV: &str = "FREENET_WEBAPP_CACHE_DIR";

/// [`default_webapp_cache_dir`] with the environment read hoisted into a
/// parameter, so the empty-value case is testable without mutating
/// process-global state.
///
/// An override that is set but EMPTY is treated as unset, deliberately.
/// `var_os` reports `FREENET_WEBAPP_CACHE_DIR=` as `Some("")` (an empty string
/// is a legitimate environment value, not an absent one), and taking that at
/// face value silently disables the very bound this directory now has: every
/// entry path derived from an empty root is RELATIVE, so the cache is written
/// under whatever directory the node happened to be started in, and the sweep's
/// `read_dir("")` fails with `ENOENT` so it evicts nothing and the cache grows
/// without limit again. Nothing is destroyed and nothing errors, so an operator
/// who exports the variable without a value (a stray `=`, an unset shell
/// variable expanded into it) gets an unbounded cache in an unexpected place
/// and no indication that anything is wrong. Falling back to the default and
/// saying so is the only outcome that is either correct or visible.
fn resolve_webapp_cache_dir(override_dir: Option<std::ffi::OsString>) -> std::path::PathBuf {
    match override_dir {
        Some(dir) if !dir.is_empty() => return std::path::PathBuf::from(dir),
        Some(_) => tracing::warn!(
            env = WEBAPP_CACHE_DIR_ENV,
            "webapp cache: override is set but empty; ignoring it and using the \
             default cache directory. An empty root would place the cache under \
             the node's working directory and disable its size bound entirely."
        ),
        None => {}
    }
    directories::ProjectDirs::from("", "The Freenet Project Inc", "freenet")
        .map(|dirs| dirs.cache_dir().to_path_buf())
        .unwrap_or_else(|| std::env::temp_dir().join("freenet"))
        .join("webapp_cache")
}

#[inline]
const fn default_token_ttl_seconds() -> u64 {
    86400 // 24 hours
}

#[inline]
const fn default_token_cleanup_interval_seconds() -> u64 {
    300 // 5 minutes
}

/// Default sustained per-user op rate (req/sec) in hosted mode. Resolves to the
/// single source of truth in `client_events::user_op_rate_limit` so the
/// operator-facing default and the limiter's in-code default never drift.
#[inline]
const fn default_per_user_op_rate_limit() -> u64 {
    crate::client_events::user_op_rate_limit::DEFAULT_PER_USER_OP_RATE_LIMIT
}

/// Default per-user op burst capacity in hosted mode.
#[inline]
const fn default_per_user_op_burst() -> u64 {
    crate::client_events::user_op_rate_limit::DEFAULT_PER_USER_OP_BURST
}

/// Default minimum seconds between hosted exports per user.
#[inline]
const fn default_per_user_export_min_interval_secs() -> u64 {
    crate::client_events::user_op_rate_limit::DEFAULT_PER_USER_EXPORT_MIN_INTERVAL_SECS
}

/// Default cap on concurrently active hosted users.
#[inline]
const fn default_hosted_max_active_users() -> u64 {
    crate::server::client_api::hosted_admission::DEFAULT_HOSTED_MAX_ACTIVE_USERS
}

impl From<SocketAddr> for WebsocketApiConfig {
    fn from(addr: SocketAddr) -> Self {
        Self {
            address: addr.ip(),
            port: addr.port(),
            token_ttl_seconds: default_token_ttl_seconds(),
            token_cleanup_interval_seconds: default_token_cleanup_interval_seconds(),
            allowed_hosts: Vec::new(),
            allowed_source_cidrs: Vec::new(),
            hosted_mode: false,
            per_user_op_rate_limit: default_per_user_op_rate_limit(),
            per_user_op_burst: default_per_user_op_burst(),
            per_user_export_min_interval_secs: default_per_user_export_min_interval_secs(),
            hosted_max_active_users: default_hosted_max_active_users(),
            custom_domain_targets: Vec::new(),
            identity_handoff_source: None,
            identity_handoff_origins: Vec::new(),
            secrets_dir: std::path::PathBuf::new(),
            webapp_cache_dir: default_webapp_cache_dir(),
            exposure: WsApiExposure::default(),
        }
    }
}

impl Default for WebsocketApiConfig {
    #[inline]
    fn default() -> Self {
        Self {
            // Loopback, matching `resolve_ws_api_address`'s default: a caller
            // that composes this config without going through
            // `ConfigArgs::build()` gets the safe bind rather than silently
            // inheriting a wildcard listener (GHSA-824h-7x5x-wfmf).
            address: default_local_address(),
            port: default_ws_api_port(),
            token_ttl_seconds: default_token_ttl_seconds(),
            token_cleanup_interval_seconds: default_token_cleanup_interval_seconds(),
            allowed_hosts: Vec::new(),
            allowed_source_cidrs: Vec::new(),
            hosted_mode: false,
            per_user_op_rate_limit: default_per_user_op_rate_limit(),
            per_user_op_burst: default_per_user_op_burst(),
            per_user_export_min_interval_secs: default_per_user_export_min_interval_secs(),
            hosted_max_active_users: default_hosted_max_active_users(),
            custom_domain_targets: Vec::new(),
            identity_handoff_source: None,
            identity_handoff_origins: Vec::new(),
            secrets_dir: std::path::PathBuf::new(),
            webapp_cache_dir: default_webapp_cache_dir(),
            exposure: WsApiExposure::default(),
        }
    }
}

/// Default listening address: `::` (IPv6 dual-stack, accepts IPv4 via mapped addresses).
#[inline]
const fn default_listening_address() -> IpAddr {
    IpAddr::V6(Ipv6Addr::UNSPECIFIED)
}

/// Default client-API address. `freenet open` probes this when the config sets
/// none, so the two must not drift.
#[inline]
pub const fn default_local_address() -> IpAddr {
    IpAddr::V6(Ipv6Addr::LOCALHOST)
}

/// How [`resolve_ws_api_address`] arrived at the client-API bind address.
///
/// Carried on the resolved [`WebsocketApiConfig`] rather than logged inline,
/// because `build()` runs BEFORE the global tracing subscriber is installed.
/// See [`WsApiExposure`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WsApiAddressSource {
    /// The operator named an address (`--ws-api-address`, `FREENET_WS_API_ADDRESS`, or
    /// a `ws-api-address` key in `config.toml` that this code could not itself
    /// have written). Used verbatim.
    ///
    /// The default for a `WebsocketApiConfig` composed directly (tests, the
    /// standalone server paths): such a caller always names its own address.
    #[default]
    Explicit,
    /// No address given and nothing configured that only makes sense for a
    /// non-local listener: loopback (`::1`, plus its `127.0.0.1` companion).
    DefaultLoopback,
    /// No address given, but in NETWORK mode with `--allowed-source-cidrs`
    /// and/or `--allowed-host` set. Widened to the wildcard `::` so
    /// invocations that were relying on the old network-mode default keep
    /// working untouched.
    AutoWidened,
}

/// How this boot decided the client API's exposure, for reporting once logging
/// exists. RUNTIME-ONLY (`#[serde(skip)]`, like `WebsocketApiConfig::secrets_dir`):
/// it describes this boot's resolution, not operator-authored TOML.
///
/// This exists because `ConfigArgs::build()` runs BEFORE
/// [`set_logger`] installs the global subscriber (see `bin/freenet.rs`), so a
/// `tracing::warn!` inside `build()` is emitted with no subscriber and goes
/// nowhere. [`Config::log_client_api_exposure`] replays the decision after the
/// subscriber exists. Do NOT move these messages back into `build()`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WsApiExposure {
    /// How the bind address was chosen.
    pub source: WsApiAddressSource,
    /// A `ws-api-address` this code could itself have auto-written, discarded
    /// from `config.toml` during the merge so it could be re-derived.
    ///
    /// `Some` only when the operator supplied no address by flag or env AND the
    /// re-derivation actually MOVED the bind. A value that re-derives to itself
    /// — the steady state from the second boot onward — is not recorded, because
    /// re-announcing an unchanged bind every boot is how a log line gets tuned
    /// out. Which direction it moved selects the message; see
    /// `Config::log_client_api_exposure`.
    pub dropped_persisted_address: Option<IpAddr>,
}

/// True for any address [`resolve_ws_api_address`] could itself have produced,
/// in this release or an earlier one: the two wildcards and the two loopbacks.
///
/// This is the migration sentinel. Releases before config format 3 persisted
/// the RESOLVED config (#6675), so a
/// `ws-api-address` in `config.toml` is just as likely to be this code's own
/// past output as an operator's choice — and the two are indistinguishable by
/// value. Treating the auto-derivable values as "not an operator choice" is
/// what lets the resolution re-run each boot:
///
/// - `::` (the network-mode auto-default since #3648) and `0.0.0.0` (before it)
///   must be re-derived, or the hardening would reach fresh installs only;
/// - the loopbacks must be re-derived too, or the FIRST post-upgrade boot would
///   persist loopback and thereby make it look explicit, permanently disabling
///   the auto-widen remedy the release note and the startup log point at.
///
/// Enumerated exactly rather than tested with `is_loopback()`, so an operator
/// who deliberately pinned some other loopback address (`127.0.0.5`, a
/// per-service loopback alias) keeps it: this code never writes that, so it is
/// a choice.
fn is_auto_derivable_ws_api_address(addr: IpAddr) -> bool {
    match addr {
        IpAddr::V4(v4) => v4 == Ipv4Addr::UNSPECIFIED || v4 == Ipv4Addr::LOCALHOST,
        IpAddr::V6(v6) => v6 == Ipv6Addr::UNSPECIFIED || v6 == Ipv6Addr::LOCALHOST,
    }
}

/// True for a `network-address` that `freenet local` has itself written into
/// the shared `config.toml`: `127.0.0.1` in early releases, `::1` later (#5798).
///
/// Enumerated exactly, like [`is_auto_derivable_ws_api_address`], so any other
/// loopback address (`127.0.0.5`, a per-service alias) is an operator's choice
/// and is kept.
fn is_local_mode_default_network_address(addr: IpAddr) -> bool {
    match addr {
        IpAddr::V4(v4) => v4 == Ipv4Addr::LOCALHOST,
        IpAddr::V6(v6) => v6 == Ipv6Addr::LOCALHOST,
    }
}

/// The loopback / wildcard address in the same family as `family_hint`.
///
/// Re-derivation must never cross address families. The primary bind is FATAL
/// while only the companion is best-effort (`server::serve_dual_stack`), so
/// handing `::1` to a host with IPv6 disabled fails with EAFNOSUPPORT and the
/// node does not start. That is unrecoverable rather than merely broken:
/// `build()` rewrites `config.toml` BEFORE the bind is attempted, and
/// `commands::rollback` does not snapshot config, so the crash-loop rollback
/// restores the previous binary onto a config that now names an unbindable
/// family and it dies identically — and rollback does not fire twice.
///
/// A node that persisted `0.0.0.0` (the pre-#3648 auto-default) has been
/// binding IPv4 successfully for its whole life; that is the only evidence
/// available about which families this host actually supports, so honour it.
/// With no hint (a fresh install) the IPv6 default stands, which is the same
/// exposure `main` already had — network mode defaulted to `::`.
fn ws_api_default_for_family(family_hint: Option<IpAddr>, wildcard: bool) -> IpAddr {
    match (family_hint, wildcard) {
        (Some(IpAddr::V4(_)), false) => IpAddr::V4(Ipv4Addr::LOCALHOST),
        (Some(IpAddr::V4(_)), true) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        (_, false) => default_local_address(),
        (_, true) => default_listening_address(),
    }
}

/// Whether a `--allowed-source-cidrs` list grants anything.
///
/// An empty list grants nothing, and neither does a list of blank strings:
/// `FREENET_ALLOWED_SOURCE_CIDRS=` declared with no value in a docker-compose
/// `.env`, a k8s ConfigMap, or a systemd `Environment=` line parses as
/// `Some(vec![""])`, and reading that as "the operator wants non-local clients"
/// would widen the bind on a node whose operator granted nothing.
fn grants_anything(list: Option<&[String]>) -> bool {
    list.is_some_and(|entries| entries.iter().any(|e| !e.trim().is_empty()))
}

/// Resolve the address the client (HTTP/WebSocket) API binds to.
///
/// The default is **loopback in both operation modes**. `OperationMode` still
/// governs ring participation and `secrets_dir(mode)`; it deliberately does NOT
/// govern who may drive the client API. Running as a network peer is a
/// statement about the overlay, not consent to expose a fully-privileged
/// control API (contract state, delegate secrets, key material) to every host
/// that can route to this machine.
///
/// Auto-widening is a BACKWARD-COMPATIBILITY measure for one flag only.
/// `--allowed-source-cidrs` is genuinely inert on a loopback socket — a
/// non-private source can never reach `::1`, so the filter it relaxes never
/// runs — which means an operator who set it and nothing else was relying on
/// the old wide network-mode default. Widening preserves that with no action.
///
/// `--allowed-host` is deliberately NOT a trigger, though an earlier cut of
/// this change made it one. It is a Host-header allowlist that is fully
/// functional on loopback, and the same-host reverse proxy is its primary
/// documented use — indeed the ONLY shape in which hosted mode's `userToken` is
/// honoured at all, since `decide_user_token` requires a loopback source. So
/// widening for it would bind every interface, for no functional gain, in the
/// commonest proxy deployment there is. A proxy on a DIFFERENT host is a
/// deliberate multi-machine choice whose operator passes `--ws-api-address`;
/// the startup log says so.
///
/// `cidrs_granted_this_boot` must come from the CLI/env values captured BEFORE
/// the `config.toml` merge. Reading the merged value would make the widen
/// sticky: one boot with the flag would pin the node to the wildcard forever,
/// and removing the flag would never narrow it back.
///
/// Widening is scoped to `OperationMode::Network` because local mode has always
/// bound loopback, so there is no wide default to preserve and widening there
/// would mean this hardening OPENED a socket that used to be closed. An
/// explicit `--ws-api-address` always wins in either mode.
fn resolve_ws_api_address(
    mode: OperationMode,
    explicit: Option<IpAddr>,
    cidrs_granted_this_boot: Option<&[String]>,
    family_hint: Option<IpAddr>,
) -> (IpAddr, WsApiAddressSource) {
    if let Some(addr) = explicit {
        return (addr, WsApiAddressSource::Explicit);
    }
    let compat_widen =
        matches!(mode, OperationMode::Network) && grants_anything(cidrs_granted_this_boot);
    if compat_widen {
        (
            ws_api_default_for_family(family_hint, true),
            WsApiAddressSource::AutoWidened,
        )
    } else {
        (
            ws_api_default_for_family(family_hint, false),
            WsApiAddressSource::DefaultLoopback,
        )
    }
}

/// Whether startup should warn that the client API is reachable beyond this
/// machine while connections can land in ONE shared secret namespace, and if
/// so, why. `None` means stay quiet.
///
/// The shared namespace is the danger. A node that is not in hosted mode hands
/// every connection its single-user context. A hosted node serves its client
/// API only to a connection that presents a user token, so it hands none of
/// them that context.
///
/// Two triggers:
/// - a **non-loopback bind** warns regardless of hosted mode: without hosted
///   mode any host that can route to the address lands in the shared
///   namespace, and with it a user token is honoured only from a loopback
///   source, so a wide bind is not the deployment hosted mode expects;
/// - **`--allowed-host` on a loopback bind with hosted mode OFF** warns. That
///   flag names a reverse proxy, and a proxy terminates the connection itself,
///   so every visitor arrives wearing the proxy's source address and the node's
///   own source-IP filters cannot tell them apart.
///
/// **Loopback + hosted mode stays quiet.** A hosted node serves its client API
/// only to a connection that presents a user token, and each token has its own
/// namespace, including behind a public proxy.
fn ws_api_shares_one_namespace_with_remote_clients(
    hosted_mode: bool,
    address: IpAddr,
    allowed_hosts: &[String],
) -> Option<&'static str> {
    if !address.is_loopback() {
        return Some(if hosted_mode {
            "the client API is bound to a non-loopback address, and hosted mode does \
             not serve remote clients that way: it serves the client API only to a \
             connection that presents a user token, and honours a token only from a \
             loopback source behind a TLS proxy, so bind loopback behind the proxy"
        } else {
            "the client API is bound to a non-loopback address, so any host that can \
             route to it can drive this node"
        });
    }
    if hosted_mode {
        return None;
    }
    if !allowed_hosts.is_empty() {
        return Some(
            "--allowed-host names a reverse proxy in front of this node, and a proxy \
             terminates the connection itself, so every visitor arrives looking local \
             and the source-IP filters cannot tell them apart",
        );
    }
    None
}

#[inline]
const fn default_ws_api_port() -> u16 {
    7509
}

#[derive(clap::Parser, Default, Debug, Clone, Serialize, Deserialize)]
pub struct ConfigPathsArgs {
    /// The configuration directory.
    #[arg(long, default_value = None, env = "CONFIG_DIR")]
    pub config_dir: Option<PathBuf>,
    /// The data directory.
    #[arg(long, default_value = None, env = "DATA_DIR")]
    pub data_dir: Option<PathBuf>,
    /// The log directory.
    #[arg(long, default_value = None, env = "LOG_DIR")]
    pub log_dir: Option<PathBuf>,
}

/// Directory under which `ConfigPathsArgs::default_dirs` places the
/// `freenet-{id}` temp data dirs.
///
/// Outside tests this is the OS temp dir, unchanged. In a unit-test build,
/// and in a build with the `simulation_tests` feature (the simulation
/// integration tests), it is a directory private to this process
/// (`$TMPDIR/freenet-test-<pid>`, see [`test_temp_root`]). `default_dirs`
/// deletes any existing `freenet-{id}` dir before reusing the name, and the
/// ids are fixed strings in the tests, so with a shared root a second test
/// process (another worktree's `cargo test` on the same machine, or a second
/// binary run in parallel) deleted this process's live data dirs mid-test and
/// the test failed with `build Config: No such file or directory`. A
/// simulation could also start from files a concurrent run of the same test
/// had just written there: a node loaded another process's persisted peer
/// cache, its bootstrap changed, and a fixed-seed run took a different path
/// (`test_quic_native_blocked_pairs_connect_over_udp_behind_nats` failed
/// that way on a busy machine and passed in CI).
#[cfg(not(any(test, feature = "simulation_tests")))]
fn default_temp_root() -> PathBuf {
    std::env::temp_dir()
}

#[cfg(any(test, feature = "simulation_tests"))]
fn default_temp_root() -> PathBuf {
    static ROOT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    ROOT.get_or_init(|| test_temp_root::claim(&std::env::temp_dir()))
        .clone()
}

/// Per-process temp roots for unit-test builds and `simulation_tests` builds.
///
/// A root is `freenet-test-<pid>`, or `freenet-test-<pid>-<n>` if that name
/// is held by another live process (for example one with the same pid in
/// another pid namespace that shares `/tmp`). Ownership is an exclusive
/// `flock` on `<root>/.owner.lock`, held for the life of the process and
/// released by the kernel when it exits. Liveness is decided by that lock
/// alone, never by the pid in the name: pid reuse, pid namespaces and other
/// users' processes all make a pid check unreliable. `flock` is only
/// reliable on a local filesystem; on NFS mounted with `nolock` or
/// `local_lock` a live root can look unlocked to another host, so `TMPDIR`
/// must be local.
///
/// On first use the sweep removes stale roots. It only touches an entry
/// whose name matches exactly what `claim` produces (`freenet-test-<digits>`
/// or `freenet-test-<digits>-<digits>`) or a tombstone
/// (`.freenet-test-reap-<digits>-<digits>`), that is a real directory (not a
/// symlink) and that is owned by this user. A root is stale when this
/// process acquires its lock and the locked file is still the one at that
/// path. While still holding the lock, the sweeper renames the root to a
/// tombstone, a name no claimer uses, and only then deletes it, so a process
/// claiming the same name meanwhile finds no directory and creates a fresh
/// one instead of having its new lock deleted by the sweeper's
/// `remove_dir_all`.
///
/// A root with NO lock file may belong to a process between `mkdir` and
/// `flock`, so it is left alone until its mtime is older than
/// [`test_temp_root::LOCKLESS_ROOT_MAX_AGE`]; it is then reaped the same way,
/// after the sweeper creates and takes its lock (so a claimer racing for the
/// name loses the `flock` and moves on). This covers a process that died in
/// that window and a partially removed root that lost its lock file. It also
/// means a LIVE owner's root is reaped if something else deletes its
/// `.owner.lock` (a manual `rm`, a `/tmp` cleaner) and the root's own entries
/// then go unchanged for that long, because nothing distinguishes it from a
/// dead owner's.
///
/// Non-unix builds have no `flock` here: they get a pid-named root (pids are
/// not shared across namespaces there), and the sweep removes other roots of
/// the right name only by the same age rule, skipping this process's own.
/// A live test process older than that age can therefore lose its root on
/// non-unix.
#[cfg(any(test, feature = "simulation_tests"))]
mod test_temp_root {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, SystemTime};

    pub(super) const PREFIX: &str = "freenet-test-";
    /// A root with no lock file is reaped once its mtime is older than this.
    /// Its owner can only legitimately lack a lock between `mkdir` and
    /// `flock`, which takes microseconds, so a day leaves a wide margin.
    pub(super) const LOCKLESS_ROOT_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);
    #[cfg(unix)]
    pub(super) const LOCK: &str = ".owner.lock";
    #[cfg(unix)]
    pub(super) const TOMBSTONE_PREFIX: &str = ".freenet-test-reap-";
    /// Sequential names tried before falling back to random suffixes.
    #[cfg(unix)]
    pub(super) const SEQUENTIAL_NAMES: u32 = 64;

    /// A fresh random value from the std hasher's per-instance keys, so no
    /// RNG dependency is needed in this test-only code.
    pub(super) fn random_u64() -> u64 {
        use std::hash::{BuildHasher, Hasher};
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u128(
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0),
        );
        h.finish()
    }

    pub(super) fn claim(tmp: &Path) -> PathBuf {
        let pid = std::process::id();
        #[cfg(unix)]
        {
            sweep(tmp, SystemTime::now());
            let mut last_failure = String::new();
            let sequential = (0..SEQUENTIAL_NAMES).map(|n| {
                if n == 0 {
                    format!("{PREFIX}{pid}")
                } else {
                    format!("{PREFIX}{pid}-{n}")
                }
            });
            // Never fall back to an unlocked or shared root.
            let random = (0..16).map(|_| format!("{PREFIX}{pid}-{}", random_u64()));
            for name in sequential.chain(random) {
                let root = tmp.join(name);
                match unix::try_own(&root) {
                    Ok(()) => return root,
                    Err(why) => last_failure = format!("{root:?}: {why}"),
                }
            }
            panic!(
                "every candidate test temp root name was refused under TMPDIR={tmp:?} \
                 (last: {last_failure}). TMPDIR must be a writable local filesystem where \
                 flock works (not NFS with nolock/local_lock)."
            );
        }
        #[cfg(not(unix))]
        {
            let root = tmp.join(format!("{PREFIX}{pid}"));
            sweep_aged_roots(tmp, &root, SystemTime::now());
            let _created = fs::create_dir_all(&root);
            root
        }
    }

    /// `s` is `min..=max` dash-separated segments, each one or more ASCII
    /// digits.
    fn digit_segments(s: &str, min: usize, max: usize) -> bool {
        let mut count = 0;
        for segment in s.split('-') {
            if segment.is_empty() || !segment.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
            count += 1;
        }
        (min..=max).contains(&count)
    }

    /// Exactly the names `claim` produces: `freenet-test-<digits>` or
    /// `freenet-test-<digits>-<digits>`.
    pub(super) fn is_root_name(name: &str) -> bool {
        name.strip_prefix(PREFIX)
            .is_some_and(|s| digit_segments(s, 1, 2))
    }

    /// Exactly the names `reap` produces: `.freenet-test-reap-<digits>-<digits>`.
    #[cfg(unix)]
    pub(super) fn is_tombstone_name(name: &str) -> bool {
        name.strip_prefix(TOMBSTONE_PREFIX)
            .is_some_and(|s| digit_segments(s, 2, 2))
    }

    /// The entry's mtime is more than [`LOCKLESS_ROOT_MAX_AGE`] before `now`.
    /// An unreadable or future mtime is not aged.
    pub(super) fn is_aged(meta: &fs::Metadata, now: SystemTime) -> bool {
        meta.modified()
            .ok()
            .and_then(|mtime| now.duration_since(mtime).ok())
            .is_some_and(|age| age > LOCKLESS_ROOT_MAX_AGE)
    }

    /// The non-unix sweep (no `flock` there): remove root-named real
    /// directories other than `own` whose mtime is older than
    /// [`LOCKLESS_ROOT_MAX_AGE`]. Compiled everywhere so unix tests cover it.
    #[cfg_attr(
        all(unix, not(test)),
        allow(
            dead_code,
            reason = "unix calls it only from its tests; a unix simulation_tests build compiles it unused"
        )
    )]
    pub(super) fn sweep_aged_roots(tmp: &Path, own: &Path, now: SystemTime) {
        let Ok(entries) = fs::read_dir(tmp) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path == own
                || !entry.file_name().to_str().is_some_and(is_root_name)
                || !entry.file_type().is_ok_and(|t| t.is_dir())
                || !fs::symlink_metadata(&path).is_ok_and(|m| is_aged(&m, now))
            {
                continue;
            }
            let _stale = fs::remove_dir_all(&path);
        }
    }

    #[cfg(unix)]
    pub(super) fn sweep(tmp: &Path, now: SystemTime) {
        let Ok(entries) = fs::read_dir(tmp) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            // `DirEntry::file_type` does not follow symlinks.
            if !entry.file_type().is_ok_and(|t| t.is_dir()) {
                continue;
            }
            let path = entry.path();
            if !unix::owned_by_me(&path) {
                continue;
            }
            if is_tombstone_name(name) {
                // Left by a sweeper that died mid-removal. A tombstone is
                // never a live root, so removing it again is harmless.
                let _stale = fs::remove_dir_all(&path);
                continue;
            }
            if !is_root_name(name) {
                continue;
            }
            let lock = match unix::try_lock_existing(&path) {
                Some(lock) => lock,
                None if fs::symlink_metadata(&path).is_ok_and(|m| is_aged(&m, now)) => {
                    // No lock we could take, but old enough to be dead if
                    // lockless. Create and take the lock ourselves: if it
                    // exists and is held (a live owner), or a claimer racing
                    // for this name took it first, the flock fails and the
                    // root is kept.
                    match unix::open_lock(&path, true).and_then(|f| unix::lock_if_current(&path, f))
                    {
                        Some(lock) => lock,
                        None => continue,
                    }
                }
                None => continue,
            };
            let _reaped = reap(tmp, &path, lock, || {});
        }
    }

    /// Remove a root whose lock `_lock` holds (until this returns): rename it
    /// to a tombstone, run `between` (a test hook standing in for a
    /// concurrent claimer), then delete the tombstone.
    #[cfg(unix)]
    pub(super) fn reap(
        tmp: &Path,
        root: &Path,
        _lock: fs::File,
        between: impl FnOnce(),
    ) -> std::io::Result<()> {
        let pid = std::process::id();
        let tombstone = tmp.join(format!("{TOMBSTONE_PREFIX}{pid}-{}", random_u64()));
        fs::rename(root, &tombstone)?;
        between();
        fs::remove_dir_all(&tombstone)
    }

    #[cfg(unix)]
    pub(super) mod unix {
        use super::LOCK;
        use std::fs::{self, File, OpenOptions};
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        use std::os::unix::io::AsRawFd;
        use std::path::Path;

        /// A real directory (not a symlink) owned by this effective user.
        pub(in super::super) fn owned_by_me(path: &Path) -> bool {
            // SAFETY: geteuid has no preconditions and cannot fail.
            let me = unsafe { libc::geteuid() };
            fs::symlink_metadata(path).is_ok_and(|m| m.is_dir() && m.uid() == me)
        }

        /// Exclusive non-blocking `flock`; `true` when acquired.
        fn flock_exclusive(file: &File) -> bool {
            // SAFETY: the fd is valid for the lifetime of `file`.
            unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) == 0 }
        }

        /// The locked file is still the one at `<root>/LOCK`, i.e. nobody
        /// removed or replaced it between our open and our flock.
        fn still_at_path(root: &Path, file: &File) -> bool {
            match (fs::symlink_metadata(root.join(LOCK)), file.metadata()) {
                (Ok(on_disk), Ok(held)) => {
                    on_disk.dev() == held.dev() && on_disk.ino() == held.ino()
                }
                _ => false,
            }
        }

        pub(in super::super) fn open_lock(root: &Path, create: bool) -> Option<File> {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(create)
                .custom_flags(libc::O_NOFOLLOW)
                .open(root.join(LOCK))
                .ok()
        }

        /// Lock `file` and confirm it is still `<root>/LOCK`.
        pub(in super::super) fn lock_if_current(root: &Path, file: File) -> Option<File> {
            (flock_exclusive(&file) && still_at_path(root, &file)).then_some(file)
        }

        /// Lock an existing root's lock file; `None` if it has none, its
        /// owner is alive, or it changed under us.
        pub(in super::super) fn try_lock_existing(root: &Path) -> Option<File> {
            lock_if_current(root, open_lock(root, false)?)
        }

        /// Create (or adopt a dead owner's) root and hold its lock for the
        /// rest of the process. `Err` says why the name could not be taken.
        pub(in super::super) fn try_own(root: &Path) -> Result<(), String> {
            fs::create_dir_all(root).map_err(|e| format!("create_dir_all failed: {e}"))?;
            if !owned_by_me(root) {
                return Err("not a real directory owned by this user".into());
            }
            let file = open_lock(root, true).ok_or("could not open the lock file")?;
            let file = lock_if_current(root, file)
                .ok_or("flock failed (held by a live process) or the lock file was replaced")?;
            // A dead owner's leftovers (same pid, reused): start empty.
            if let Ok(entries) = fs::read_dir(root) {
                for entry in entries.flatten() {
                    if entry.file_name() == LOCK {
                        continue;
                    }
                    let path = entry.path();
                    let _leftover = if entry.file_type().is_ok_and(|t| t.is_dir()) {
                        fs::remove_dir_all(&path)
                    } else {
                        fs::remove_file(&path)
                    };
                }
            }
            // Held until the process exits; the kernel releases it then.
            std::mem::forget(file);
            Ok(())
        }
    }
}

impl ConfigPathsArgs {
    fn merge(&mut self, other: ConfigPaths) {
        self.config_dir.get_or_insert(other.config_dir);
        self.data_dir.get_or_insert(other.data_dir);
        self.log_dir = self.log_dir.take().or(other.log_dir);
    }

    fn default_dirs(id: Option<&str>) -> std::io::Result<Either<ProjectDirs, PathBuf>> {
        // if id is set, most likely we are running tests or in simulated mode
        let default_dir: Either<_, _> = if cfg!(any(test, debug_assertions)) || id.is_some() {
            let base_name = if let Some(id) = id {
                format!("freenet-{id}")
            } else {
                "freenet".into()
            };
            let temp_path = default_temp_root().join(&base_name);

            // Clean up stale temp directories from previous test runs that may have
            // different permissions (common on shared CI runners). If we can't remove
            // the stale directory (permission denied, in use, etc.), use a unique
            // fallback path with process ID to avoid conflicts.
            if temp_path.exists() && fs::remove_dir_all(&temp_path).is_err() {
                let unique_path =
                    default_temp_root().join(format!("{}-{}", base_name, std::process::id()));
                // Clean up any stale unique path too (unlikely but possible)
                let _cleanup = fs::remove_dir_all(&unique_path);
                return Ok(Either::Right(unique_path));
            }
            Either::Right(temp_path)
        } else {
            Either::Left(
                ProjectDirs::from(QUALIFIER, ORGANIZATION, APPLICATION)
                    .ok_or(std::io::ErrorKind::NotFound)?,
            )
        };
        Ok(default_dir)
    }

    pub fn build(self, id: Option<&str>) -> std::io::Result<ConfigPaths> {
        // Used by the Windows migration block below; suppress warning on other platforms.
        #[allow(unused_variables)]
        let has_custom_data_dir = self.data_dir.is_some();
        let app_data_dir = self
            .data_dir
            .map(Ok::<_, std::io::Error>)
            .unwrap_or_else(|| {
                let default_dirs = Self::default_dirs(id)?;
                let Either::Left(defaults) = default_dirs else {
                    unreachable!("default_dirs should return Left if data_dir is None and id is not set for temp dir")
                };
                // Use data_local_dir (Local AppData on Windows) instead of
                // data_dir (Roaming AppData). Roaming syncs across domain-joined
                // machines and is not appropriate for node data (contracts, DB).
                // See #3739.
                Ok(defaults.data_local_dir().to_path_buf())
            })?;
        // Migrate data from old Roaming path to new Local path on Windows.
        // Before #3739, data was stored in %APPDATA% (Roaming) by mistake.
        // If the old path has data and the new path doesn't, move it.
        #[cfg(target_os = "windows")]
        if !has_custom_data_dir && id.is_none() {
            if let Ok(Either::Left(ref proj)) = Self::default_dirs(None) {
                let old_roaming = proj.data_dir().to_path_buf();
                if old_roaming != app_data_dir
                    && old_roaming.join("contracts").exists()
                    && !app_data_dir.join("contracts").exists()
                {
                    tracing::info!(
                        old = ?old_roaming,
                        new = ?app_data_dir,
                        "Migrating data from Roaming to Local AppData"
                    );
                    // Ensure the parent directory exists before rename.
                    // On a fresh Local AppData install, the intermediate dirs
                    // (e.g., "The Freenet Project Inc/Freenet") won't exist yet.
                    // A failure here surfaces as the rename's error below.
                    if let Some(parent) = app_data_dir.parent() {
                        drop(fs::create_dir_all(parent));
                    }
                    if let Err(e) = fs::rename(&old_roaming, &app_data_dir) {
                        tracing::warn!(
                            error = %e,
                            "Failed to migrate data directory; starting fresh"
                        );
                        // rename can fail across drives; a fresh start is fine
                        // since the node will re-fetch contracts from the network.
                    }
                }
            }
        }

        let contracts_dir = app_data_dir.join("contracts");
        let delegates_dir = app_data_dir.join("delegates");
        let secrets_dir = app_data_dir.join("secrets");
        let db_dir = app_data_dir.join("db");
        // Wasmtime's compile cache is relocated onto the data-dir mount (#4683)
        // so it (a) shares the mount whose free space sizes the disk budget and
        // (b) is measurable as freenet's own on-disk usage. Its default OS-cache
        // location is neither. A sibling of the data dirs, created below.
        let wasmtime_cache_dir = app_data_dir.join("wasmtime-cache");

        if !contracts_dir.exists() {
            fs::create_dir_all(&contracts_dir)?;
            fs::create_dir_all(contracts_dir.join("local"))?;
        }

        if !delegates_dir.exists() {
            fs::create_dir_all(&delegates_dir)?;
            fs::create_dir_all(delegates_dir.join("local"))?;
        }

        if !secrets_dir.exists() {
            fs::create_dir_all(&secrets_dir)?;
            fs::create_dir_all(secrets_dir.join("local"))?;
        }

        if !db_dir.exists() {
            fs::create_dir_all(&db_dir)?;
            fs::create_dir_all(db_dir.join("local"))?;
        }

        if !wasmtime_cache_dir.exists() {
            fs::create_dir_all(&wasmtime_cache_dir)?;
        }

        let event_log = app_data_dir.join("_EVENT_LOG");
        if !event_log.exists() {
            fs::write(&event_log, [])?;
            let mut local_file = event_log.clone();
            local_file.set_file_name("_EVENT_LOG_LOCAL");
            fs::write(local_file, [])?;
        }

        let config_dir = self
            .config_dir
            .map(Ok::<_, std::io::Error>)
            .unwrap_or_else(|| {
                let default_dirs = Self::default_dirs(id)?;
                let Either::Left(defaults) = default_dirs else {
                    unreachable!("default_dirs should return Left if config_dir is None and id is not set for temp dir")
                };
                Ok(defaults.config_dir().to_path_buf())
            })?;

        let log_dir = self.log_dir.or_else(get_log_dir);

        Ok(ConfigPaths {
            config_dir,
            data_dir: app_data_dir,
            contracts_dir,
            delegates_dir,
            secrets_dir,
            db_dir,
            wasmtime_cache_dir,
            event_log,
            log_dir,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigPaths {
    #[serde(alias = "contracts-dir")]
    contracts_dir: PathBuf,
    #[serde(alias = "delegates-dir")]
    delegates_dir: PathBuf,
    #[serde(alias = "secrets-dir")]
    secrets_dir: PathBuf,
    #[serde(alias = "db-dir")]
    db_dir: PathBuf,
    #[serde(alias = "event-log")]
    event_log: PathBuf,
    #[serde(alias = "data-dir")]
    data_dir: PathBuf,
    #[serde(alias = "config-dir")]
    config_dir: PathBuf,
    #[serde(default = "get_log_dir", alias = "log-dir")]
    log_dir: Option<PathBuf>,
    /// Relocated wasmtime compile-cache directory (#4683). `#[serde(default)]`
    /// so a `config.toml` persisted before this field existed deserializes with
    /// an empty path; `build()` always re-derives the real one from the data
    /// dir, so the persisted value is never load-bearing.
    #[serde(default, alias = "wasmtime-cache-dir")]
    wasmtime_cache_dir: PathBuf,
}

impl ConfigPaths {
    pub fn db_dir(&self, mode: OperationMode) -> PathBuf {
        match mode {
            OperationMode::Local => self.db_dir.join("local"),
            OperationMode::Network => self.db_dir.to_owned(),
        }
    }

    pub fn with_db_dir(mut self, db_dir: PathBuf) -> Self {
        self.db_dir = db_dir;
        self
    }

    pub fn contracts_dir(&self, mode: OperationMode) -> PathBuf {
        match mode {
            OperationMode::Local => self.contracts_dir.join("local"),
            OperationMode::Network => self.contracts_dir.to_owned(),
        }
    }

    pub fn with_contract_dir(mut self, contracts_dir: PathBuf) -> Self {
        self.contracts_dir = contracts_dir;
        self
    }

    pub fn delegates_dir(&self, mode: OperationMode) -> PathBuf {
        match mode {
            OperationMode::Local => self.delegates_dir.join("local"),
            OperationMode::Network => self.delegates_dir.to_owned(),
        }
    }

    pub fn with_delegates_dir(mut self, delegates_dir: PathBuf) -> Self {
        self.delegates_dir = delegates_dir;
        self
    }

    pub fn config_dir(&self) -> PathBuf {
        self.config_dir.clone()
    }

    /// Directory holding `config.toml` and `gateways.toml` for `mode`.
    ///
    /// `local` mode uses [`LOCAL_CONFIG_SUBDIR`] under the config dir, like
    /// the per-mode data, secrets and event-log paths, so a `freenet local`
    /// run never rewrites the file the network service reads (#6779).
    pub fn config_file_dir(&self, mode: OperationMode) -> PathBuf {
        match mode {
            OperationMode::Local => self.config_dir.join(LOCAL_CONFIG_SUBDIR),
            OperationMode::Network => self.config_dir.clone(),
        }
    }

    pub fn data_dir(&self) -> PathBuf {
        self.data_dir.clone()
    }

    /// Relocated wasmtime compile-cache directory (#4683). Not mode-split: the
    /// compile cache is keyed by (engine config + WASM bytes) and shared across
    /// local/network runtimes on the same node.
    pub fn wasmtime_cache_dir(&self) -> PathBuf {
        self.wasmtime_cache_dir.clone()
    }

    pub fn secrets_dir(&self, mode: OperationMode) -> PathBuf {
        match mode {
            OperationMode::Local => self.secrets_dir.join("local"),
            OperationMode::Network => self.secrets_dir.to_owned(),
        }
    }

    pub fn with_secrets_dir(mut self, secrets_dir: PathBuf) -> Self {
        self.secrets_dir = secrets_dir;
        self
    }

    pub fn event_log(&self, mode: OperationMode) -> PathBuf {
        match mode {
            OperationMode::Local => {
                let mut local_file = self.event_log.clone();
                local_file.set_file_name("_EVENT_LOG_LOCAL");
                local_file
            }
            OperationMode::Network => self.event_log.to_owned(),
        }
    }

    pub fn log_dir(&self) -> Option<&Path> {
        self.log_dir.as_deref()
    }

    pub fn with_event_log(mut self, event_log: PathBuf) -> Self {
        self.event_log = event_log;
        self
    }

    pub fn iter(&self) -> ConfigPathsIter<'_> {
        ConfigPathsIter {
            curr: 0,
            config_paths: self,
        }
    }

    fn path_by_index(&self, index: usize) -> (bool, &PathBuf) {
        match index {
            0 => (true, &self.contracts_dir),
            1 => (true, &self.delegates_dir),
            2 => (true, &self.secrets_dir),
            3 => (true, &self.db_dir),
            4 => (true, &self.data_dir),
            5 => (false, &self.event_log),
            6 => (true, &self.config_dir),
            7 => (true, &self.wasmtime_cache_dir),
            _ => panic!("invalid path index"),
        }
    }

    const MAX_PATH_INDEX: usize = 7;
}

pub struct ConfigPathsIter<'a> {
    curr: usize,
    config_paths: &'a ConfigPaths,
}

impl<'a> Iterator for ConfigPathsIter<'a> {
    /// The first is whether this path is a directory or a file.
    type Item = (bool, &'a PathBuf);

    fn next(&mut self) -> Option<Self::Item> {
        if self.curr > ConfigPaths::MAX_PATH_INDEX {
            None
        } else {
            let path = self.config_paths.path_by_index(self.curr);
            self.curr += 1;
            Some(path)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(ConfigPaths::MAX_PATH_INDEX))
    }
}

impl core::iter::FusedIterator for ConfigPathsIter<'_> {}

impl Config {
    pub fn db_dir(&self) -> PathBuf {
        self.config_paths.db_dir(self.mode)
    }

    pub fn contracts_dir(&self) -> PathBuf {
        self.config_paths.contracts_dir(self.mode)
    }

    /// Relocated wasmtime compile-cache directory (#4683). Not mode-split.
    pub fn wasmtime_cache_dir(&self) -> PathBuf {
        self.config_paths.wasmtime_cache_dir()
    }

    pub fn delegates_dir(&self) -> PathBuf {
        self.config_paths.delegates_dir(self.mode)
    }

    pub fn secrets_dir(&self) -> PathBuf {
        self.config_paths.secrets_dir(self.mode)
    }

    pub fn event_log(&self) -> PathBuf {
        self.config_paths.event_log(self.mode)
    }

    /// Whether this node should write the local append-only diagnostic event
    /// log at [`Self::event_log`].
    ///
    /// Resolves the mode-dependent default: ON in `local` mode (a single-node
    /// dev mode where the log is the point, and where `fdev verify-state`
    /// consumes `_EVENT_LOG_LOCAL`), OFF in `network` mode (what end users
    /// run). An explicit `--enable-event-log` flag, `FREENET_ENABLE_EVENT_LOG`
    /// env var, or `enable-event-log` config key always wins.
    ///
    /// This does NOT gate the telemetry that feeds telemetry.freenet.org —
    /// that is a separate `TelemetryReporter` sink fed in-memory off the same
    /// event stream (#4968).
    pub fn event_log_enabled(&self) -> bool {
        self.enable_event_log
            .unwrap_or(matches!(self.mode, OperationMode::Local))
    }

    pub fn config_dir(&self) -> PathBuf {
        self.config_paths.config_dir()
    }

    /// Directory holding this node's `config.toml` and `gateways.toml`:
    /// [`ConfigPaths::config_file_dir`] for the node's mode (#6779).
    pub fn config_file_dir(&self) -> PathBuf {
        self.config_paths.config_file_dir(self.mode)
    }

    pub fn data_dir(&self) -> PathBuf {
        self.config_paths.data_dir()
    }
}

#[derive(Debug, Serialize, Deserialize, Default)]
struct Gateways {
    pub gateways: Vec<GatewayConfig>,
}

impl Gateways {
    /// Merges `other` into `self`, deduplicating by address. On collision, `self`'s
    /// entry takes precedence. Preserves insertion order (`self` entries first).
    pub fn merge_and_deduplicate(&mut self, other: Gateways) {
        let mut seen: HashSet<Address> = HashSet::new();
        let mut merged = Vec::with_capacity(self.gateways.len() + other.gateways.len());
        for gw in self.gateways.drain(..).chain(other.gateways) {
            if seen.insert(gw.address.clone()) {
                merged.push(gw);
            }
        }
        self.gateways = merged;
    }

    pub fn save_to_file(&self, path: &Path) -> anyhow::Result<()> {
        // Ensure parent directory exists (fixes Windows first-run where config dir may not exist)
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let content = toml::to_string(self)?;
        fs::write(path, content)?;
        Ok(())
    }
}

/// True when `path` exists and parses as a gateways file holding no entries.
/// An absent, unreadable or malformed file is not an explicit empty list.
fn gateways_file_is_empty_list(path: &Path) -> bool {
    fs::read_to_string(path)
        .ok()
        .and_then(|content| parse_gateways_toml(&content, "gateways.toml").ok())
        .is_some_and(|g| g.gateways.is_empty())
}

/// Gateway addresses in `local` (the on-disk `gateways.toml` cache) absent
/// from `remote` (the freshly fetched index) — the entries the remote-index
/// replacement is about to drop. Surfaced as a warning so an operator-pinned
/// `--gateway` peer is never discarded silently (#4275).
fn gateways_dropped_by_remote_replace(
    local: &[GatewayConfig],
    remote: &[GatewayConfig],
) -> Vec<Address> {
    let remote_addrs: HashSet<&Address> = remote.iter().map(|g| &g.address).collect();
    local
        .iter()
        .filter(|g| !remote_addrs.contains(&g.address))
        .map(|g| g.address.clone())
        .collect()
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct GatewayConfig {
    /// Address of the gateway. It can be either a hostname or an IP address and port.
    pub address: Address,

    /// Path to the public key of the gateway: an X25519 key as 64 hex
    /// characters or base58 (see [`TransportPublicKey::from_text`]). Files the
    /// node writes, and the published index key files, are hex, which every
    /// release reads.
    #[serde(rename = "public_key", alias = "public-key")]
    pub public_key_path: PathBuf,

    /// Optional location of the gateway.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<f64>,

    /// Whether the gateway takes QUIC-native joins (#5940, phase B): a joiner
    /// may then try a native connection to it before today's join
    /// (`operations::connect::native::GATEWAY_NATIVE_JOIN_PERCENT`). Set in
    /// the published index only once the gateway admits native joins. Absent
    /// means false, and false is not written, so a cache with no marked
    /// gateway is written as before. A release without this field ignores
    /// the key (serde skips unknown keys here).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub native: bool,
}

impl PartialEq for GatewayConfig {
    fn eq(&self, other: &Self) -> bool {
        self.address == other.address
    }
}

impl Eq for GatewayConfig {}

impl std::hash::Hash for GatewayConfig {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.address.hash(state);
    }
}

/// A gateway address as it appears in `gateways.toml`.
///
/// # On-disk formats (all accepted on deserialize, see [`Address`]'s
/// `Deserialize` impl)
///
/// New, preferred form — host and port as separate fields, port optional and
/// defaulting to [`DEFAULT_GATEWAY_PORT`]:
///
/// ```toml
/// [gateways.address]
/// host = "gw1.freenet.org"
/// port = 31337            # optional; defaults to 31337 when omitted
/// ```
///
/// Legacy forms (still parsed so existing deployments keep working):
///
/// ```toml
/// [gateways.address]
/// hostname = "gw1.freenet.org:31337"   # host[:port] packed into one string
/// ```
///
/// ```toml
/// [gateways.address]
/// host_address = "203.0.113.1:31337" # a fully-resolved socket address
/// ```
#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub enum Address {
    /// Separate host and port. This is the canonical form emitted on serialize.
    ///
    /// `port` is always populated (defaulted to [`DEFAULT_GATEWAY_PORT`] when
    /// omitted on the wire) so the serialized form is unambiguous and
    /// round-trips.
    Host { host: String, port: u16 },
    /// Legacy: host with an optional `:port` suffix packed into one string.
    Hostname(String),
    /// Legacy: a fully-resolved socket address.
    HostAddress(SocketAddr),
}

// Custom `Serialize` emits each variant as a *flat* table so the on-disk form
// is symmetric with `Deserialize` (below) and matches the legacy wire format
// exactly (e.g. `hostname = "..."`). The derived enum `Serialize` would instead
// nest the struct variant under its own key (`[address.host]`), which neither
// the deserializer nor old binaries expect.
impl Serialize for Address {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;
        match self {
            Address::Host { host, port } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("host", host)?;
                map.serialize_entry("port", port)?;
                map.end()
            }
            Address::Hostname(hostname) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("hostname", hostname)?;
                map.end()
            }
            Address::HostAddress(addr) => {
                let mut map = serializer.serialize_map(Some(1))?;
                // SocketAddr serializes as its string form ("ip:port") here,
                // matching the legacy `host_address = "..."` representation.
                map.serialize_entry("host_address", &addr.to_string())?;
                map.end()
            }
        }
    }
}

// Custom `Deserialize` so a single `Address` table can be one of three shapes:
//   { host = "...", port = N? }  (new)
//   { hostname = "host[:port]" } (legacy)
//   { host_address = "ip:port" } (legacy)
//
// We deserialize into an intermediate that captures whichever key is present,
// then validate that exactly one address form was supplied. A hand-written
// impl (rather than `#[serde(untagged)]`) keeps the error messages precise and
// lets `port` default to `DEFAULT_GATEWAY_PORT` for the new `host` form.
impl<'de> Deserialize<'de> for Address {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct AddressRepr {
            host: Option<String>,
            port: Option<u16>,
            hostname: Option<String>,
            #[serde(alias = "host-address")]
            host_address: Option<SocketAddr>,
        }

        let repr = AddressRepr::deserialize(deserializer)?;

        // `port` is only meaningful alongside `host`.
        if repr.port.is_some() && repr.host.is_none() {
            return Err(serde::de::Error::custom(
                "gateway address `port` is only valid together with `host`; \
                 for the legacy single-string form put the port inside `hostname` \
                 (e.g. hostname = \"example.com:31337\")",
            ));
        }

        match (repr.host, repr.hostname, repr.host_address) {
            (Some(host), None, None) => Ok(Address::Host {
                host,
                port: repr.port.unwrap_or(DEFAULT_GATEWAY_PORT),
            }),
            (None, Some(hostname), None) => Ok(Address::Hostname(hostname)),
            (None, None, Some(addr)) => Ok(Address::HostAddress(addr)),
            (None, None, None) => Err(serde::de::Error::custom(
                "gateway address must specify one of `host`, `hostname`, or `host_address`",
            )),
            _ => Err(serde::de::Error::custom(
                "gateway address must specify exactly one of `host`, `hostname`, or `host_address`",
            )),
        }
    }
}

/// Global async executor abstraction for spawning tasks.
///
/// This abstraction allows swapping the underlying executor for deterministic
/// simulation testing. In production, it delegates to tokio. For deterministic
/// simulation, use Turmoil which provides deterministic task scheduling.
///
/// # Usage
/// ```ignore
/// use freenet::config::GlobalExecutor;
/// GlobalExecutor::spawn(async { /* task */ });
/// ```
pub struct GlobalExecutor;

impl GlobalExecutor {
    /// Returns the runtime handle if it was initialized or none if it was already
    /// running on the background.
    pub(crate) fn initialize_async_rt() -> Option<Runtime> {
        if tokio::runtime::Handle::try_current().is_ok() {
            tracing::debug!(target: "freenet::diagnostics::thread_explosion", "GlobalExecutor: runtime exists");
            None
        } else {
            tracing::warn!(target: "freenet::diagnostics::thread_explosion", "GlobalExecutor: Creating fallback runtime");
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.enable_all().thread_name("freenet-node");
            if cfg!(debug_assertions) {
                builder.worker_threads(2).max_blocking_threads(2);
            }
            Some(builder.build().expect("failed to build tokio runtime"))
        }
    }

    #[inline]
    pub fn spawn<R: Send + 'static>(
        f: impl Future<Output = R> + Send + 'static,
    ) -> tokio::task::JoinHandle<R> {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(f)
        } else if let Some(rt) = &*ASYNC_RT {
            tracing::warn!(target: "freenet::diagnostics::thread_explosion", "GlobalExecutor::spawn using fallback");
            rt.spawn(f)
        } else {
            unreachable!("ASYNC_RT should be initialized if Handle::try_current fails")
        }
    }
}

// =============================================================================
// GlobalRng - Deterministic RNG abstraction for simulation testing
// =============================================================================

use rand::rngs::SmallRng;
use rand::{Rng, RngCore, SeedableRng};

static THREAD_INDEX_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

std::thread_local! {
    static THREAD_RNG: std::cell::RefCell<Option<SmallRng>> = const { std::cell::RefCell::new(None) };
    static THREAD_INDEX: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    static THREAD_SEED: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Global RNG abstraction for deterministic simulation testing.
///
/// In production mode (no seed set), this delegates to the system RNG.
/// In simulation mode (seed set via `set_seed`), this uses a deterministic
/// seeded RNG that produces reproducible results.
///
/// # Test Isolation
///
/// For test isolation, prefer `scoped_seed()` or `SeedGuard` over `set_seed()`:
///
/// ```ignore
/// use freenet::config::GlobalRng;
///
/// // Option 1: Scoped seed (recommended for tests)
/// // Automatically clears seed when closure returns
/// GlobalRng::scoped_seed(0xDEADBEEF, || {
///     let value = GlobalRng::random_range(0..100); // Deterministic
/// });
/// // Seed automatically cleared here
///
/// // Option 2: RAII guard (for complex control flow)
/// {
///     let _guard = GlobalRng::seed_guard(0xDEADBEEF);
///     let value = GlobalRng::random_range(0..100); // Deterministic
/// } // Seed automatically cleared when guard drops
///
/// // Option 3: Manual set/clear (use with caution)
/// GlobalRng::set_seed(0xDEADBEEF);
/// // ... operations ...
/// GlobalRng::clear_seed(); // Don't forget this!
/// ```
pub struct GlobalRng;

/// RAII guard that clears the GlobalRng seed when dropped.
///
/// This ensures test isolation by automatically restoring the RNG to
/// production mode (system randomness) when the guard goes out of scope,
/// even if the test panics.
///
/// # Example
/// ```ignore
/// use freenet::config::GlobalRng;
///
/// #[test]
/// fn my_deterministic_test() {
///     let _guard = GlobalRng::seed_guard(12345);
///     // All RNG operations are now deterministic
///     assert_eq!(GlobalRng::random_range(0..100), 42); // Always same value
/// } // Guard drops here, seed is cleared
/// ```
pub struct SeedGuard {
    // Private field prevents external construction
    _private: (),
}

impl Drop for SeedGuard {
    fn drop(&mut self) {
        GlobalRng::clear_seed();
    }
}

impl GlobalRng {
    /// Sets the thread-local seed for deterministic RNG.
    ///
    /// **Warning:** For test isolation, prefer `scoped_seed()` or `seed_guard()`
    /// which automatically clean up the seed state.
    ///
    /// Call this at test/simulation startup for reproducibility.
    /// Must call `clear_seed()` when done to avoid affecting other tests.
    ///
    /// This is purely thread-local — parallel tests on different threads are fully isolated.
    pub fn set_seed(seed: u64) {
        THREAD_SEED.with(|s| s.set(Some(seed)));
        THREAD_RNG.with(|rng| {
            *rng.borrow_mut() = None;
        });
        // Pin thread index to 0 so the derived RNG seed is deterministic
        // regardless of which OS thread runs this test (see #2733).
        THREAD_INDEX.with(|idx| idx.set(Some(0)));
    }

    /// Give the current thread index `idx`, as if it were the `idx`-th
    /// thread to ask. Only for a fresh thread that has not asked yet: a
    /// thread-local derived from the index (the nonce counter, or a seeded or
    /// reset stream-id counter) is initialized on first use and does not see a
    /// later change. Unseeded threads draw stream ids from a process-wide
    /// counter that does not read it.
    #[cfg(test)]
    pub(crate) fn pin_thread_index_for_test(idx: u64) {
        THREAD_INDEX.with(|c| c.set(Some(idx)));
    }

    /// Clears the simulation seed, reverting to system RNG.
    pub fn clear_seed() {
        THREAD_SEED.with(|s| s.set(None));
        THREAD_RNG.with(|rng| {
            *rng.borrow_mut() = None;
        });
        THREAD_INDEX.with(|idx| idx.set(None));
    }

    /// Returns the deterministic thread index for the current thread.
    ///
    /// Each thread gets a unique index from the global `THREAD_INDEX_COUNTER`.
    /// This is used by thread-local ID counters to compute non-overlapping offset blocks.
    ///
    /// Indices are never reused, so a long-running node's index keeps growing
    /// with every thread it creates (tens of thousands within days). Any
    /// `idx * block` arithmetic must be wide enough or wrap safely, and must
    /// not reach bits that carry meaning (#6143).
    pub fn thread_index() -> u64 {
        THREAD_INDEX.with(|c| match c.get() {
            Some(idx) => idx,
            None => {
                let idx = THREAD_INDEX_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                c.set(Some(idx));
                idx
            }
        })
    }

    /// Returns true if a simulation seed is set for the current thread.
    pub fn is_seeded() -> bool {
        THREAD_SEED.with(|s| s.get()).is_some()
    }

    /// Creates a RAII guard that sets the seed and clears it on drop.
    ///
    /// This is the recommended way to use deterministic RNG in tests,
    /// as it guarantees cleanup even if the test panics.
    ///
    /// # Example
    /// ```ignore
    /// let _guard = GlobalRng::seed_guard(12345);
    /// // All operations here use seeded RNG
    /// let x = GlobalRng::random_range(0..100);
    /// // Guard drops at end of scope, seed cleared automatically
    /// ```
    pub fn seed_guard(seed: u64) -> SeedGuard {
        Self::set_seed(seed);
        SeedGuard { _private: () }
    }

    /// Executes a closure with a seeded RNG, then clears the seed.
    ///
    /// This is the safest way to use deterministic RNG in tests:
    /// - The seed is automatically cleared when the closure returns
    /// - Works correctly even if the closure panics (uses catch_unwind internally)
    ///
    /// # Example
    /// ```ignore
    /// let result = GlobalRng::scoped_seed(12345, || {
    ///     // Deterministic operations
    ///     GlobalRng::random_range(0..100)
    /// });
    /// // Seed is cleared here, regardless of success or panic
    /// ```
    pub fn scoped_seed<F, R>(seed: u64, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        let _guard = Self::seed_guard(seed);
        f()
    }

    /// Runs `f` with this thread's seeded RNG replaced by one seeded from
    /// the thread's seed and `stream`, then puts the thread's RNG back
    /// exactly as it was (also if `f` panics). Draws inside `f` are
    /// repeatable and do not move the main stream, so a component that
    /// takes randomness when it is built (the simulated QUIC endpoint)
    /// changes no other random choice in the run. Without a seed
    /// (production) it runs `f` with the system RNG, unchanged.
    pub fn with_side_stream<F, R>(stream: u64, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        struct Restore(Option<SmallRng>);
        impl Drop for Restore {
            fn drop(&mut self) {
                let saved = self.0.take();
                THREAD_RNG.with(|rng| *rng.borrow_mut() = saved);
            }
        }
        let Some(seed) = THREAD_SEED.with(|s| s.get()) else {
            return f();
        };
        // Both inputs pass through a mixer (SplitMix64's finalizer), so no
        // stream id makes the side seed equal the main seed by construction.
        fn mix(mut z: u64) -> u64 {
            z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        let side = SmallRng::seed_from_u64(mix(seed ^ mix(stream)));
        let _restore = Restore(THREAD_RNG.with(|rng| rng.borrow_mut().replace(side)));
        f()
    }

    /// Executes a closure with access to the RNG.
    /// Uses seeded RNG if set via `set_seed()`, otherwise system RNG.
    #[inline]
    pub fn with_rng<F, R>(f: F) -> R
    where
        F: FnOnce(&mut dyn RngCore) -> R,
    {
        // Thread-local seed only — no global fallback. This ensures parallel tests
        // on different threads are fully isolated.
        let seed = THREAD_SEED.with(|s| s.get());

        if let Some(seed) = seed {
            // Simulation mode: use thread-local seeded RNG
            THREAD_RNG.with(|rng_cell| {
                let mut rng_ref = rng_cell.borrow_mut();
                if rng_ref.is_none() {
                    let thread_seed =
                        seed.wrapping_add(Self::thread_index().wrapping_mul(0x9E3779B97F4A7C15));
                    *rng_ref = Some(SmallRng::seed_from_u64(thread_seed));
                }
                f(rng_ref.as_mut().unwrap())
            })
        } else {
            // Production mode: use system RNG
            f(&mut rand::rng())
        }
    }

    /// Generate a random value in the given range.
    #[inline]
    pub fn random_range<T, R>(range: R) -> T
    where
        T: rand::distr::uniform::SampleUniform,
        R: rand::distr::uniform::SampleRange<T>,
    {
        Self::with_rng(|rng| rng.random_range(range))
    }

    /// Generate a random boolean with the given probability of being true.
    #[inline]
    pub fn random_bool(probability: f64) -> bool {
        Self::with_rng(|rng| rng.random_bool(probability))
    }

    /// Choose a random element from a slice.
    #[inline]
    pub fn choose<T>(slice: &[T]) -> Option<&T> {
        if slice.is_empty() {
            None
        } else {
            let idx = Self::random_range(0..slice.len());
            Some(&slice[idx])
        }
    }

    /// Shuffle a slice in place.
    #[inline]
    pub fn shuffle<T>(slice: &mut [T]) {
        Self::with_rng(|rng| {
            use rand::seq::SliceRandom;
            slice.shuffle(rng);
        })
    }

    /// Fill a byte slice with random data.
    #[inline]
    pub fn fill_bytes(dest: &mut [u8]) {
        Self::with_rng(|rng| rng.fill_bytes(dest))
    }

    /// Generate a random u64.
    #[inline]
    pub fn random_u64() -> u64 {
        Self::with_rng(|rng| rng.random())
    }

    /// Generate a random u32.
    #[inline]
    pub fn random_u32() -> u32 {
        Self::with_rng(|rng| rng.random())
    }
}

// =============================================================================
// Global Simulation Time
// =============================================================================

// Thread-local simulation time: allows parallel simulation tests without interference.
std::thread_local! {
    static SIMULATION_TIME_MS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    static SIMULATION_TIME_COUNTER: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Global simulation time configuration for deterministic testing.
///
/// In production mode (no simulation time set), ULID generation uses real system time.
/// In simulation mode, a configurable base time is used, ensuring reproducible transaction IDs.
///
/// # Usage
///
/// ```ignore
/// use freenet::config::GlobalSimulationTime;
///
/// // Set simulation time to a known epoch
/// GlobalSimulationTime::set_time_ms(1704067200000); // 2024-01-01 00:00:00 UTC
///
/// // All ULIDs generated after this use simulation time
/// let tx = Transaction::new::<SomeOp>();
///
/// // Clear when done
/// GlobalSimulationTime::clear_time();
/// ```
pub struct GlobalSimulationTime;

impl GlobalSimulationTime {
    /// Sets the simulation time base in milliseconds since Unix epoch (thread-local).
    ///
    /// All subsequent ULID generations on this thread will use this time (with auto-increment).
    pub fn set_time_ms(time_ms: u64) {
        SIMULATION_TIME_MS.with(|t| t.set(Some(time_ms)));
        SIMULATION_TIME_COUNTER.with(|c| c.set(0));
    }

    /// Clears the simulation time, reverting to system time (thread-local).
    pub fn clear_time() {
        SIMULATION_TIME_MS.with(|t| t.set(None));
        SIMULATION_TIME_COUNTER.with(|c| c.set(0));
    }

    /// Returns the current time in milliseconds for ULID generation.
    ///
    /// If simulation time is set, returns simulation time + counter increment.
    /// Otherwise, returns real system time.
    pub fn current_time_ms() -> u64 {
        SIMULATION_TIME_MS.with(|t| {
            if let Some(base_time) = t.get() {
                let counter = SIMULATION_TIME_COUNTER.with(|c| {
                    let val = c.get();
                    c.set(val + 1);
                    val
                });
                base_time.saturating_add(counter)
            } else {
                use std::time::{SystemTime, UNIX_EPOCH};
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("system time before unix epoch")
                    .as_millis() as u64
            }
        })
    }

    /// Returns the current time in milliseconds WITHOUT incrementing the counter.
    ///
    /// Use this for read-only time checks like elapsed time calculations.
    /// For ULID generation, use `current_time_ms()` which ensures uniqueness.
    pub fn read_time_ms() -> u64 {
        SIMULATION_TIME_MS.with(|t| {
            if let Some(base_time) = t.get() {
                let counter = SIMULATION_TIME_COUNTER.with(|c| c.get());
                base_time.saturating_add(counter)
            } else {
                use std::time::{SystemTime, UNIX_EPOCH};
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("system time before unix epoch")
                    .as_millis() as u64
            }
        })
    }

    /// Returns true if simulation time is set (thread-local).
    pub fn is_simulation_time() -> bool {
        SIMULATION_TIME_MS.with(|t| t.get().is_some())
    }

    /// Generates a deterministic ULID using GlobalRng and simulation time.
    ///
    /// When both GlobalRng and GlobalSimulationTime are configured:
    /// - Timestamp: Uses simulation time base + monotonic counter
    /// - Random: Uses seeded RNG from GlobalRng
    ///
    /// When not in simulation mode, uses regular `Ulid::generate()`.
    pub fn new_ulid() -> ulid::Ulid {
        use ulid::Ulid;

        if GlobalRng::is_seeded() || Self::is_simulation_time() {
            // Deterministic mode: construct ULID manually
            let timestamp_ms = Self::current_time_ms();

            // Generate 80 bits of random data using GlobalRng
            let mut random_bytes = [0u8; 10];
            GlobalRng::fill_bytes(&mut random_bytes);

            // Construct ULID: 48-bit timestamp (ms) + 80-bit random
            // ULID format: TTTTTTTTTTRRRRRRRRRRRRRRRRRRRRR (T=timestamp, R=random)
            let ts = (timestamp_ms as u128) << 80;
            let rand_high = (random_bytes[0] as u128) << 72;
            let rand_mid = u64::from_be_bytes([
                random_bytes[1],
                random_bytes[2],
                random_bytes[3],
                random_bytes[4],
                random_bytes[5],
                random_bytes[6],
                random_bytes[7],
                random_bytes[8],
            ]) as u128;
            let rand_low = (random_bytes[9] as u128) << 56;
            let ulid_value = ts | rand_high | (rand_mid << 8) | rand_low;

            Ulid(ulid_value)
        } else {
            // Production mode: use standard ULID generation
            Ulid::generate()
        }
    }
}

// =============================================================================
// Simulation Transport Optimization
// =============================================================================

std::thread_local! {
    static SIMULATION_TRANSPORT_OPT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SIMULATION_IDLE_TIMEOUT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SIMULATION_FORCE_NOOP_GATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SIMULATION_FORCED_NOOP_GATE_CONNECTIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Test-only: treat every remote as running a release at or above
/// `UNTRACKED_ACK_NOOP_MIN_VERSION` (#5795), so the receive-side "do not ack
/// a capable peer's NoOps" gate is ON even though simulated peers all report
/// the current, pre-floor crate version.
///
/// Thread-local, like [`SimulationTransportOpt`], so concurrent tests do not
/// interfere: it applies to connections CREATED on the calling thread while
/// enabled (the decision is fixed in `PeerConnection::new`). Honoured only in
/// `test` / `testing` builds; a release binary ignores it. For a whole-suite
/// local run, `FREENET_TEST_FORCE_NOOP_GATE=1` enables it on every thread.
pub struct SimulationForceNoopGate;

impl SimulationForceNoopGate {
    /// Force the gate on for connections created on this thread.
    pub fn enable() {
        SIMULATION_FORCE_NOOP_GATE.with(|f| f.set(true));
    }

    /// Stop forcing the gate on this thread.
    pub fn disable() {
        SIMULATION_FORCE_NOOP_GATE.with(|f| f.set(false));
    }

    /// Number of connections created on this thread with the gate forced on,
    /// so a test can prove the override actually reached the transport.
    pub fn forced_connection_count() -> u64 {
        SIMULATION_FORCED_NOOP_GATE_CONNECTIONS.with(|c| c.get())
    }

    /// Record one connection created with the gate forced on.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn record_forced_connection() {
        SIMULATION_FORCED_NOOP_GATE_CONNECTIONS.with(|c| c.set(c.get() + 1));
    }

    /// Whether the gate is forced on for this thread.
    pub fn is_enabled() -> bool {
        static FROM_ENV: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        SIMULATION_FORCE_NOOP_GATE.with(|f| f.get())
            || *FROM_ENV.get_or_init(|| {
                std::env::var("FREENET_TEST_FORCE_NOOP_GATE").is_ok_and(|v| v == "1")
            })
    }
}

/// Opt-in transport timer optimization for large-scale simulations.
///
/// When enabled, the transport layer uses relaxed timer intervals (5x slower ACK,
/// resend, and rate-update checks) and disables keepalive pings. This dramatically
/// reduces tokio scheduler overhead for 100+ node simulations where ~15K connections
/// would otherwise create ~900K timer firings per second of virtual time.
///
/// This is a separate flag from `GlobalSimulationTime` because some simulation tests
/// need realistic keepalive behavior (e.g., connection timeout tests). Only
/// large-scale simulations that prioritize throughput should enable this.
///
/// # Safety
///
/// Only affects code paths in `PeerConnection::recv()` and `RealTime::supports_keepalive()`.
/// Production code never sets this flag — it is only called from `run_simulation_direct()`
/// which is gated behind `#[cfg(any(test, feature = "testing"))]`.
pub struct SimulationTransportOpt;

impl SimulationTransportOpt {
    /// Enable relaxed transport timers for the current thread.
    pub fn enable() {
        SIMULATION_TRANSPORT_OPT.with(|f| f.set(true));
    }

    /// Disable relaxed transport timers (restore production behavior).
    pub fn disable() {
        SIMULATION_TRANSPORT_OPT.with(|f| f.set(false));
    }

    /// Returns `true` if relaxed transport timers are enabled on this thread.
    pub fn is_enabled() -> bool {
        SIMULATION_TRANSPORT_OPT.with(|f| f.get())
    }
}

/// Extended idle timeout for simulation connections.
///
/// In `start_paused(true)` simulations, virtual time can jump past the default
/// 120s idle timeout when tasks await `spawn_blocking` (WASM execution). This
/// causes spurious connection drops even with keepalive enabled, because tokio
/// auto-advances time while the blocking thread pool runs.
///
/// This flag is separate from `SimulationTransportOpt` because ALL simulation
/// sizes need the extended timeout, whereas only large simulations (50+ nodes)
/// benefit from relaxed ACK intervals and disabled keepalive.
pub struct SimulationIdleTimeout;

impl SimulationIdleTimeout {
    /// Enable extended idle timeout for the current thread.
    pub fn enable() {
        SIMULATION_IDLE_TIMEOUT.with(|f| f.set(true));
    }

    /// Disable extended idle timeout (restore production behavior).
    pub fn disable() {
        SIMULATION_IDLE_TIMEOUT.with(|f| f.set(false));
    }

    /// Returns `true` if extended idle timeout is enabled on this thread.
    pub fn is_enabled() -> bool {
        SIMULATION_IDLE_TIMEOUT.with(|f| f.get())
    }
}

// =============================================================================
// Global Test Metrics (for simulation testing)
// =============================================================================

// Thread-local test metrics: allows parallel simulation tests without interference.
std::thread_local! {
    static GLOBAL_RESYNC_REQUESTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// ResyncRequests emitted specifically because a DELTA FAILED TO APPLY —
    /// the #2763 summary-caching signal, counted at the decision that makes it
    /// rather than inferred from the total (#5510).
    static GLOBAL_DELTA_FAILURE_RESYNCS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_DELTA_SENDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_DELTA_SEND_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Fan-out legs skipped because the peer's cached summary already matched
    /// ours (the pre-existing mechanism, counted for #5147 diagnosis).
    static GLOBAL_FANOUT_SUMMARY_SKIPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Fan-out targets dropped because the originator named them (#5147).
    static GLOBAL_BROADCAST_TARGETS_SUPPRESSED: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// Fan-out legs dropped because the target was the delivering peer (#5147).
    static GLOBAL_BROADCAST_SENDER_SKIPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Simulation fan-out legs held back by the per-pair spacing (#5842).
    static GLOBAL_BROADCAST_LEGS_SPACED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Inbound broadcast payloads that reached a terminal classification
    /// (#5147). Denominator for the duplicate-delivery ratio.
    static GLOBAL_BROADCAST_DELIVERIES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The subset of those that carried nothing new — a deduped duplicate, or
    /// a merge that moved no state (#5147).
    static GLOBAL_REDUNDANT_BROADCAST_DELIVERIES: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// Received payloads skipped because they were already merged into the
    /// node's current state (`crate::ring::applied_payloads`).
    static GLOBAL_ALREADY_APPLIED_SKIPS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    static GLOBAL_FULL_STATE_SENDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_FULL_STATE_SEND_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PENDING_OP_INSERTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PENDING_OP_REMOVES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_LONGEST_EVENT_LOOP_EVENT_NANOS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PENDING_OP_HWM: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PENDING_OP_SKIPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_NEIGHBOR_HOSTING_UPDATES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Recipients dropped from a proactive summary notification because they
    /// are advertised co-hosts the broadcast already covered (#4965).
    static GLOBAL_NOTIFICATION_COHOSTS_SKIPPED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Recipients a proactive summary notification actually SENT to — the cost
    /// side of the pair above, which only ever counted the saving.
    static GLOBAL_NOTIFICATION_TARGETS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // Hosting advertisement retractions emitted on stop-hosting (eviction).
    // Advertisement-layer reliability + retraction, #4642 spec step 1.
    static GLOBAL_NEIGHBOR_HOSTING_RETRACTIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_ANTI_STARVATION_TRIGGERS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // Terminal advertisement consult (hosting redesign piece C, invariant 5).
    static GLOBAL_TERMINAL_CONSULT_ATTEMPTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_TERMINAL_CONSULT_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_TERMINAL_CONSULT_RESOLVED_FOUND: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_TERMINAL_CONSULT_STILL_NOT_FOUND: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // Summary-first PUT (#4642 step 3-bis) — PUT-bytes-by-case falsifier.
    // Count + bytes for the new-contract case (no holder found; full state
    // ships hop-by-hop via the existing `PutMsg::Request` path).
    static GLOBAL_PUT_PROBE_NEW_CONTRACT_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_CLIENT_PUT_SUCCESSES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_CLIENT_PUT_FAILURES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PUT_UNDELIVERED_ATTEMPTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PUT_RETRY_ADVANCES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PUT_LIVE_HOP_REASKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PUT_PROBE_NEW_CONTRACT_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // Count + bytes for the existing-mesh case (holder found; only a
    // `StateDelta` ships via `ProbeReconcile`).
    static GLOBAL_PUT_PROBE_EXISTING_MESH_DELTA_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PUT_PROBE_EXISTING_MESH_DELTA_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // Count + bytes for a holder found whose delta was about as large as the
    // state, so the full state shipped through the full-state driver (#6675).
    static GLOBAL_PUT_PROBE_LARGE_DELTA_FULL_STATE_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_PUT_PROBE_LARGE_DELTA_FULL_STATE_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // UPDATE broadcast merges skipped by the per-contract merge-failure backoff
    // (poison-contract quarantine, #4861).
    static GLOBAL_MERGES_SUPPRESSED_BY_BACKOFF: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // ResyncRequest emissions / ResyncResponse sends suppressed by the resync
    // rate limiters (#4861). Response suppression is split by which limiter
    // fired: the per-(peer, contract) limit vs the global per-contract cap
    // (#4864 review — indistinguishable in telemetry when shared).
    static GLOBAL_RESYNC_REQUESTS_SUPPRESSED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_RESYNC_RESPONSES_SUPPRESSED_PER_PEER: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_RESYNC_RESPONSES_SUPPRESSED_GLOBAL: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_RESYNC_RESPONSES_UNSOLICITED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // Hash-first summary exchange falsifiers (#4965). See the `record_*`
    // rustdoc on `GlobalTestMetrics` for what each one proves.
    static GLOBAL_SUMMARY_DIGEST_MSGS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_SUMMARY_FULL_MSGS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_SUMMARY_FULL_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // #4965 agreement rate, split by MESSAGE SHAPE rather than by emitter.
    //
    // The emitter tag (#5052) is `#[serde(skip)]`, so an INBOUND SummaryDigests
    // always decodes as `Other` — the receiver, which is the only side that can
    // judge agreement, cannot know which send site produced it. Entry count is
    // the best available proxy and needs no wire change: the notification and
    // rejection emitters are single-entry BY CONSTRUCTION, and only
    // `InterestsReply` — the ~5-min heartbeat — is genuinely multi-entry (see
    // `outbound_message_mix::SummariesDetail`).
    //
    // Known contamination, stated so the number is not over-read, and it is
    // larger than a heartbeat edge case: `ChangeInterestsReply` is single-entry
    // 100% of the time (measured mean exactly 1.000, `max_entries` 1, over
    // 418,476 messages on 1,284 peers), because `broadcast_change_interests`
    // gossips one contract per message. Corrected 2026-08-12 (#5153 review F1) —
    // this said "both reply emitters are multi-entry", which is what made the
    // proxy look clean. A narrow heartbeat (a peer pair sharing exactly ONE
    // contract) contaminates too, but is the smaller term. So the single bucket
    // is "state-change-driven sites PLUS interest-churn replies PLUS narrow
    // heartbeats": directional evidence, not attribution, and the send-side
    // per-emitter census in `outbound_message_mix` is what makes the
    // contamination subtractable rather than assumed.
    /// Peak size of the digest arm's per-hash local-summary cache (#4965).
    /// The observable for the RETENTION bound: the cache holds owned summary
    /// clones, so its peak entry count is what decides whether a hostile
    /// message can accumulate hundreds of MB.
    static GLOBAL_SUMMARY_CACHE_PEAK: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_SUMMARY_AGREE_SINGLE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_SUMMARY_AGREE_MULTI: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_SUMMARY_MISMATCH_SINGLE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_SUMMARY_MISMATCH_MULTI: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GLOBAL_SUMMARY_BYTE_REQUESTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Global test metrics for tracking events across the simulation network.
///
/// These counters are incremented by production code and read by tests to verify
/// correct behavior. They should only be used in testing scenarios.
///
/// # Usage in Tests
///
/// ```ignore
/// use freenet::config::GlobalTestMetrics;
///
/// // Reset at test start
/// GlobalTestMetrics::reset();
///
/// // Run simulation...
///
/// // Check results
/// assert_eq!(GlobalTestMetrics::resync_requests(), 0,
///     "No resyncs should be needed with correct summary caching");
/// ```
pub struct GlobalTestMetrics;

impl GlobalTestMetrics {
    /// Resets all test metrics to zero (thread-local). Call at the start of each test.
    pub fn reset() {
        GLOBAL_RESYNC_REQUESTS.with(|c| c.set(0));
        GLOBAL_DELTA_FAILURE_RESYNCS.with(|c| c.set(0));
        GLOBAL_DELTA_SENDS.with(|c| c.set(0));
        GLOBAL_DELTA_SEND_BYTES.with(|c| c.set(0));
        GLOBAL_FANOUT_SUMMARY_SKIPS.with(|c| c.set(0));
        GLOBAL_BROADCAST_TARGETS_SUPPRESSED.with(|c| c.set(0));
        GLOBAL_BROADCAST_SENDER_SKIPS.with(|c| c.set(0));
        GLOBAL_BROADCAST_LEGS_SPACED.with(|c| c.set(0));
        GLOBAL_BROADCAST_DELIVERIES.with(|c| c.set(0));
        GLOBAL_REDUNDANT_BROADCAST_DELIVERIES.with(|c| c.set(0));
        GLOBAL_ALREADY_APPLIED_SKIPS.with(|c| c.set(0));
        GLOBAL_FULL_STATE_SENDS.with(|c| c.set(0));
        GLOBAL_FULL_STATE_SEND_BYTES.with(|c| c.set(0));
        GLOBAL_PENDING_OP_INSERTS.with(|c| c.set(0));
        GLOBAL_PENDING_OP_SKIPS.with(|c| c.set(0));
        GLOBAL_PENDING_OP_REMOVES.with(|c| c.set(0));
        GLOBAL_LONGEST_EVENT_LOOP_EVENT_NANOS.with(|c| c.set(0));
        GLOBAL_PENDING_OP_HWM.with(|c| c.set(0));
        GLOBAL_NEIGHBOR_HOSTING_UPDATES.with(|c| c.set(0));
        GLOBAL_NOTIFICATION_COHOSTS_SKIPPED.with(|c| c.set(0));
        GLOBAL_NOTIFICATION_TARGETS.with(|c| c.set(0));
        GLOBAL_NEIGHBOR_HOSTING_RETRACTIONS.with(|c| c.set(0));
        GLOBAL_ANTI_STARVATION_TRIGGERS.with(|c| c.set(0));
        GLOBAL_TERMINAL_CONSULT_ATTEMPTS.with(|c| c.set(0));
        GLOBAL_TERMINAL_CONSULT_HITS.with(|c| c.set(0));
        GLOBAL_TERMINAL_CONSULT_RESOLVED_FOUND.with(|c| c.set(0));
        GLOBAL_TERMINAL_CONSULT_STILL_NOT_FOUND.with(|c| c.set(0));
        GLOBAL_PUT_PROBE_NEW_CONTRACT_COUNT.with(|c| c.set(0));
        GLOBAL_CLIENT_PUT_SUCCESSES.with(|c| c.set(0));
        GLOBAL_CLIENT_PUT_FAILURES.with(|c| c.set(0));
        GLOBAL_PUT_UNDELIVERED_ATTEMPTS.with(|c| c.set(0));
        GLOBAL_PUT_RETRY_ADVANCES.with(|c| c.set(0));
        GLOBAL_PUT_LIVE_HOP_REASKS.with(|c| c.set(0));
        GLOBAL_PUT_PROBE_NEW_CONTRACT_BYTES.with(|c| c.set(0));
        GLOBAL_PUT_PROBE_EXISTING_MESH_DELTA_COUNT.with(|c| c.set(0));
        GLOBAL_PUT_PROBE_EXISTING_MESH_DELTA_BYTES.with(|c| c.set(0));
        GLOBAL_PUT_PROBE_LARGE_DELTA_FULL_STATE_COUNT.with(|c| c.set(0));
        GLOBAL_PUT_PROBE_LARGE_DELTA_FULL_STATE_BYTES.with(|c| c.set(0));
        GLOBAL_MERGES_SUPPRESSED_BY_BACKOFF.with(|c| c.set(0));
        GLOBAL_RESYNC_REQUESTS_SUPPRESSED.with(|c| c.set(0));
        GLOBAL_RESYNC_RESPONSES_SUPPRESSED_PER_PEER.with(|c| c.set(0));
        GLOBAL_RESYNC_RESPONSES_SUPPRESSED_GLOBAL.with(|c| c.set(0));
        GLOBAL_RESYNC_RESPONSES_UNSOLICITED.with(|c| c.set(0));
        GLOBAL_SUMMARY_DIGEST_MSGS.with(|c| c.set(0));
        GLOBAL_SUMMARY_FULL_MSGS.with(|c| c.set(0));
        GLOBAL_SUMMARY_FULL_BYTES.with(|c| c.set(0));
        GLOBAL_SUMMARY_CACHE_PEAK.with(|c| c.set(0));
        GLOBAL_SUMMARY_AGREE_SINGLE.with(|c| c.set(0));
        GLOBAL_SUMMARY_AGREE_MULTI.with(|c| c.set(0));
        GLOBAL_SUMMARY_MISMATCH_SINGLE.with(|c| c.set(0));
        GLOBAL_SUMMARY_MISMATCH_MULTI.with(|c| c.set(0));
        GLOBAL_SUMMARY_BYTE_REQUESTS.with(|c| c.set(0));
    }

    /// Records that a ResyncRequest was received.
    /// Called from production code when handling ResyncRequest messages.
    pub fn record_resync_request() {
        GLOBAL_RESYNC_REQUESTS.with(|c| c.set(c.get() + 1));
    }

    /// Returns the total number of ResyncRequests received since last reset.
    ///
    /// This is the TOTAL across every cause. Since #5510 there are several — a
    /// delta that failed to apply, a queue-full broadcast drop, and a
    /// rate-limited broadcast drop (with a fourth, the trailing coalesced
    /// repair, once #5525 lands) — so a test that means "no delta failed" must
    /// use [`Self::delta_failure_resyncs`] instead.
    /// Asserting zero on this total makes any new, legitimate resync source
    /// look like the #2763 regression.
    pub fn resync_requests() -> u64 {
        GLOBAL_RESYNC_REQUESTS.with(|c| c.get())
    }

    /// Records a ResyncRequest emitted because a DELTA FAILED TO APPLY.
    ///
    /// Recorded at the branch that makes that decision (the `is_delta &&
    /// !queue_full` arm of the broadcast driver), never derived by subtracting
    /// other causes from the total — the shape
    /// `.claude/rules/bug-prevention-patterns.md` warns about, where a
    /// subtraction silently absorbs every other cause and keeps reporting a
    /// plausible number after the thing it claims to measure is gone.
    pub fn record_delta_failure_resync() {
        GLOBAL_DELTA_FAILURE_RESYNCS.with(|c| c.set(c.get() + 1));
    }

    /// ResyncRequests emitted because a delta failed to apply — the precise
    /// #2763 summary-caching signal.
    pub fn delta_failure_resyncs() -> u64 {
        GLOBAL_DELTA_FAILURE_RESYNCS.with(|c| c.get())
    }

    /// Records that an UPDATE broadcast merge was skipped by the per-contract
    /// merge-failure backoff (poison-contract quarantine, #4861).
    pub fn record_merge_suppressed_by_backoff() {
        GLOBAL_MERGES_SUPPRESSED_BY_BACKOFF.with(|c| c.set(c.get() + 1));
    }

    /// Returns the number of merges skipped by the merge-failure backoff since
    /// last reset.
    pub fn merges_suppressed_by_backoff() -> u64 {
        GLOBAL_MERGES_SUPPRESSED_BY_BACKOFF.with(|c| c.get())
    }

    /// Records that a `ResyncRequest` emission was suppressed by the per-contract
    /// resync emit rate limiter (#4861).
    pub fn record_resync_request_suppressed() {
        GLOBAL_RESYNC_REQUESTS_SUPPRESSED.with(|c| c.set(c.get() + 1));
    }

    /// Returns the number of ResyncRequest emissions suppressed since last reset.
    pub fn resync_requests_suppressed() -> u64 {
        GLOBAL_RESYNC_REQUESTS_SUPPRESSED.with(|c| c.get())
    }

    /// Records a `ResyncResponse` send suppressed by the per-(peer, contract)
    /// responder rate limiter (#4861).
    pub fn record_resync_response_suppressed_per_peer() {
        GLOBAL_RESYNC_RESPONSES_SUPPRESSED_PER_PEER.with(|c| c.set(c.get() + 1));
    }

    /// Records a `ResyncResponse` send suppressed by the GLOBAL per-contract
    /// responder cap (#4861 / #4864 review — separate counter so the two
    /// limiters are distinguishable in telemetry).
    pub fn record_resync_response_suppressed_global() {
        GLOBAL_RESYNC_RESPONSES_SUPPRESSED_GLOBAL.with(|c| c.set(c.get() + 1));
    }

    /// Returns ResyncResponse sends suppressed by the per-(peer, contract)
    /// limiter since last reset.
    pub fn resync_responses_suppressed_per_peer() -> u64 {
        GLOBAL_RESYNC_RESPONSES_SUPPRESSED_PER_PEER.with(|c| c.get())
    }

    /// Returns ResyncResponse sends suppressed by the global per-contract cap
    /// since last reset.
    pub fn resync_responses_suppressed_global() -> u64 {
        GLOBAL_RESYNC_RESPONSES_SUPPRESSED_GLOBAL.with(|c| c.get())
    }

    /// Records a received `ResyncResponse` DROPPED because it had no matching
    /// outstanding `ResyncRequest` — unsolicited or replayed, or TTL-expired
    /// (#4864 round-8, Codex P1). The apply is refused before any WASM runs.
    pub fn record_resync_response_unsolicited() {
        GLOBAL_RESYNC_RESPONSES_UNSOLICITED.with(|c| c.set(c.get() + 1));
    }

    /// Returns the number of unsolicited/replayed ResyncResponses dropped since
    /// last reset.
    pub fn resync_responses_unsolicited() -> u64 {
        GLOBAL_RESYNC_RESPONSES_UNSOLICITED.with(|c| c.get())
    }

    /// Returns total ResyncResponse sends suppressed (per-peer + global) since
    /// last reset.
    pub fn resync_responses_suppressed() -> u64 {
        Self::resync_responses_suppressed_per_peer() + Self::resync_responses_suppressed_global()
    }

    /// Records a fan-out leg skipped by the summary-match gate.
    pub fn record_fanout_summary_skip() {
        GLOBAL_FANOUT_SUMMARY_SKIPS.with(|c| c.set(c.get() + 1));
    }

    /// Fan-out legs skipped by the summary-match gate since reset.
    pub fn fanout_summary_skips() -> u64 {
        GLOBAL_FANOUT_SUMMARY_SKIPS.with(|c| c.get())
    }

    /// Records one fan-out target dropped because the originator's list named
    /// it (#5147).
    ///
    /// Incremented BY the filter in `get_broadcast_targets_update`, alongside
    /// its own `skipped_covered` field, never re-derived from the difference
    /// between the resolved co-host set and the final target set — that
    /// subtraction also absorbs the sender, self, and resolve-failure filters,
    /// so it would keep reporting a plausible number after this filter is
    /// deleted. The simulation's discriminator rests on this counter going to
    /// exactly 0 when the feature is off, which a derived count would not do.
    pub fn record_broadcast_target_suppressed() {
        GLOBAL_BROADCAST_TARGETS_SUPPRESSED.with(|c| c.set(c.get() + 1));
    }

    /// Records that the peer which delivered this update was dropped from our
    /// own fan-out (#5147 sender exclusion).
    ///
    /// A FOURTH terminal outcome for an offered leg, alongside sent /
    /// summary-skipped / list-suppressed. It needs its own counter for the same
    /// reason the others do — it is incremented by the filter that makes the
    /// decision, not derived at a call site — and because without it the
    /// simulation's leg-accounting identity is short by exactly the number of
    /// sender exclusions, which reads as the two arms having done different
    /// amounts of work when they did not.
    pub fn record_broadcast_sender_skipped() {
        GLOBAL_BROADCAST_SENDER_SKIPS.with(|c| c.set(c.get() + 1));
    }

    /// Records one simulation fan-out leg held back because its
    /// `(contract, peer)` was sent to inside the spacing interval (#5842).
    /// Counted by the check that holds it.
    pub fn record_broadcast_leg_spaced() {
        GLOBAL_BROADCAST_LEGS_SPACED.with(|c| c.set(c.get() + 1));
    }

    /// Fan-out legs held back by the per-pair spacing since reset.
    pub fn broadcast_legs_spaced() -> u64 {
        GLOBAL_BROADCAST_LEGS_SPACED.with(|c| c.get())
    }

    /// Fan-out legs dropped because the target was the delivering peer.
    pub fn broadcast_sender_skips() -> u64 {
        GLOBAL_BROADCAST_SENDER_SKIPS.with(|c| c.get())
    }

    /// Fan-out targets suppressed by the originator target list since reset.
    pub fn broadcast_targets_suppressed() -> u64 {
        GLOBAL_BROADCAST_TARGETS_SUPPRESSED.with(|c| c.get())
    }

    /// Records one inbound broadcast payload reaching a terminal outcome, and
    /// whether it carried anything new (#5147).
    ///
    /// Called from `PayloadMix::record_receiver_terminal` — the ONE place that
    /// classifies an inbound broadcast — so the redundancy count is produced by
    /// the code making the decision rather than re-derived from set sizes
    /// elsewhere. See `.claude/rules/bug-prevention-patterns.md`, "Metric
    /// describing a filtering decision, re-derived at the call site": a
    /// subtraction across two collections silently absorbs every other filter
    /// between them and keeps reporting a plausible number after the filter it
    /// claims to measure is gone.
    ///
    /// A `Failed` outcome is counted as a delivery but NOT as redundant: the
    /// payload may well have carried something new and the merge simply broke.
    /// Calling a failure redundant would flatter any change that increased
    /// merge failures.
    pub fn record_broadcast_delivery(redundant: bool) {
        GLOBAL_BROADCAST_DELIVERIES.with(|c| c.set(c.get() + 1));
        if redundant {
            GLOBAL_REDUNDANT_BROADCAST_DELIVERIES.with(|c| c.set(c.get() + 1));
        }
    }

    /// Count one received payload skipped because it was already merged into
    /// the node's current state. Called only from
    /// `PayloadMix::record_already_applied`, at the skip decision.
    pub fn record_already_applied_skip() {
        GLOBAL_ALREADY_APPLIED_SKIPS.with(|c| c.set(c.get() + 1));
    }

    /// Received payloads skipped as already applied since reset.
    pub fn already_applied_skips() -> u64 {
        GLOBAL_ALREADY_APPLIED_SKIPS.with(|c| c.get())
    }

    /// Inbound broadcast payloads that reached a terminal outcome since reset.
    pub fn broadcast_deliveries() -> u64 {
        GLOBAL_BROADCAST_DELIVERIES.with(|c| c.get())
    }

    /// Those of [`Self::broadcast_deliveries`] that changed nothing.
    pub fn redundant_broadcast_deliveries() -> u64 {
        GLOBAL_REDUNDANT_BROADCAST_DELIVERIES.with(|c| c.get())
    }

    /// Records that a delta of `payload_bytes` was sent in a state change
    /// broadcast. Called from p2p_protoc.rs when sent_delta = true.
    pub fn record_delta_send(payload_bytes: usize) {
        GLOBAL_DELTA_SENDS.with(|c| c.set(c.get() + 1));
        GLOBAL_DELTA_SEND_BYTES.with(|c| c.set(c.get() + payload_bytes as u64));
    }

    /// Returns the total number of delta sends since last reset.
    pub fn delta_sends() -> u64 {
        GLOBAL_DELTA_SENDS.with(|c| c.get())
    }

    /// Payload bytes of every delta counted by [`Self::delta_sends`].
    pub fn delta_send_bytes() -> u64 {
        GLOBAL_DELTA_SEND_BYTES.with(|c| c.get())
    }

    /// Records that a full state of `payload_bytes` was sent in a state change
    /// broadcast. Called from p2p_protoc.rs when sent_delta = false.
    pub fn record_full_state_send(payload_bytes: usize) {
        GLOBAL_FULL_STATE_SENDS.with(|c| c.set(c.get() + 1));
        GLOBAL_FULL_STATE_SEND_BYTES.with(|c| c.set(c.get() + payload_bytes as u64));
    }

    /// Returns the total number of full state sends since last reset.
    pub fn full_state_sends() -> u64 {
        GLOBAL_FULL_STATE_SENDS.with(|c| c.get())
    }

    /// Payload bytes of every full state counted by [`Self::full_state_sends`].
    pub fn full_state_send_bytes() -> u64 {
        GLOBAL_FULL_STATE_SEND_BYTES.with(|c| c.get())
    }

    pub fn record_pending_op_insert() {
        GLOBAL_PENDING_OP_INSERTS.with(|c| c.set(c.get() + 1));
    }

    pub fn pending_op_inserts() -> u64 {
        GLOBAL_PENDING_OP_INSERTS.with(|c| c.get())
    }

    /// Records how long a node's event loop spent handling one event, keeping
    /// the longest. Every node's event loop on this thread shares the figure.
    pub fn record_event_loop_event(elapsed: std::time::Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        GLOBAL_LONGEST_EVENT_LOOP_EVENT_NANOS.with(|c| c.set(c.get().max(nanos)));
    }

    /// The longest time any node's event loop on this thread spent on one event
    /// since the last reset. A loop busy that long received nothing else.
    pub fn longest_event_loop_event() -> std::time::Duration {
        std::time::Duration::from_nanos(GLOBAL_LONGEST_EVENT_LOOP_EVENT_NANOS.with(|c| c.get()))
    }

    pub fn record_pending_op_remove() {
        GLOBAL_PENDING_OP_REMOVES.with(|c| c.set(c.get() + 1));
    }

    pub fn pending_op_removes() -> u64 {
        GLOBAL_PENDING_OP_REMOVES.with(|c| c.get())
    }

    /// A waiter install was refused because a LIVE incumbent already held the tx.
    ///
    /// Expected to stay at zero: the invariant is one live waiter per tx per
    /// node, so a non-zero count means either a genuine collision or that the
    /// guard is refusing a legitimate waiter — the latter otherwise surfaces
    /// only as a driver retry with nothing pointing back here.
    pub fn record_pending_op_skip() {
        GLOBAL_PENDING_OP_SKIPS.with(|c| c.set(c.get() + 1));
    }

    pub fn pending_op_skips() -> u64 {
        GLOBAL_PENDING_OP_SKIPS.with(|c| c.get())
    }

    /// Track high-water mark for pending_op_results size.
    pub fn record_pending_op_size(len: u64) {
        GLOBAL_PENDING_OP_HWM.with(|c| c.set(c.get().max(len)));
    }

    pub fn pending_op_high_water_mark() -> u64 {
        GLOBAL_PENDING_OP_HWM.with(|c| c.get())
    }

    pub fn record_neighbor_hosting_update() {
        GLOBAL_NEIGHBOR_HOSTING_UPDATES.with(|c| c.set(c.get() + 1));
    }

    pub fn neighbor_hosting_updates() -> u64 {
        GLOBAL_NEIGHBOR_HOSTING_UPDATES.with(|c| c.get())
    }

    /// A proactive summary notification skipped `n` advertised co-hosts,
    /// because the broadcast to them already carried the summary in
    /// `sender_summary_bytes` (#4965).
    ///
    /// Exists because the simulation-level effect of that exclusion is NOT
    /// visible in `delta_sends` / `full_state_sends`: measured on the co-host
    /// mesh scenario, reverting the exclusion left both metrics bit-identical
    /// (140 / 6), so a test asserting on them alone would pass whether or not
    /// the change was present. This counter is the one signal that actually
    /// moves, which is what makes
    /// `test_cohost_mesh_update_fanout_stays_delta_dominated` a test OF the
    /// change rather than merely a test that runs alongside it.
    pub fn record_notification_cohosts_skipped(n: u64) {
        GLOBAL_NOTIFICATION_COHOSTS_SKIPPED.with(|c| c.set(c.get() + n));
    }

    pub fn notification_cohosts_skipped() -> u64 {
        GLOBAL_NOTIFICATION_COHOSTS_SKIPPED.with(|c| c.get())
    }

    /// A proactive summary notification ATTEMPTED to `n` recipients.
    ///
    /// Attempted, not delivered: `n` is the resolved recipient set, counted
    /// once per notification round, before the per-peer enqueue can fail. That
    /// matches what the cost question asks (how many messages this mechanism
    /// puts on the wire) and matches its sibling `notification_cohosts_skipped`,
    /// which is likewise an intent count. Do not read it as an ack.
    ///
    /// The cost half of the pair. `notification_cohosts_skipped` counts only
    /// what the #4965 exclusion SAVED, so for as long as it stood alone the
    /// simulation could see this mechanism getting cheaper and could not see it
    /// getting more expensive.
    ///
    /// That asymmetry is not academic: #5190's fix restores notifications to
    /// every peer the #5147 target list suppresses, and the A/B rig that exists
    /// specifically to judge #5147 measured the 13 sends it saved while being
    /// structurally blind to the ~429 messages it added. The trade could only
    /// be argued, not measured. **A counter for a mechanism's saving needs its
    /// twin for the mechanism's cost, or the rig can only ever return good
    /// news.**
    pub fn record_notification_targets(n: u64) {
        GLOBAL_NOTIFICATION_TARGETS.with(|c| c.set(c.get() + n));
    }

    pub fn notification_targets() -> u64 {
        GLOBAL_NOTIFICATION_TARGETS.with(|c| c.get())
    }

    /// A hosting advertisement retraction was emitted because this node stopped
    /// hosting a contract (eviction). Advertisement-layer reliability +
    /// retraction, #4642 spec step 1 — see `NeighborHostingManager::on_contract_unhosted`.
    pub fn record_neighbor_hosting_retraction() {
        GLOBAL_NEIGHBOR_HOSTING_RETRACTIONS.with(|c| c.set(c.get() + 1));
    }

    pub fn neighbor_hosting_retractions() -> u64 {
        GLOBAL_NEIGHBOR_HOSTING_RETRACTIONS.with(|c| c.get())
    }

    pub fn record_anti_starvation_trigger() {
        GLOBAL_ANTI_STARVATION_TRIGGERS.with(|c| c.set(c.get() + 1));
    }

    pub fn anti_starvation_triggers() -> u64 {
        GLOBAL_ANTI_STARVATION_TRIGGERS.with(|c| c.get())
    }

    // --- Terminal advertisement consult (hosting redesign piece C) ---
    //
    // Aggregate scalars measuring whether the terminal consult actually
    // closes findability dead-ends (invariant 5). Thread-local, so under
    // the single-threaded simulation runner they aggregate across all sim
    // nodes and a test can assert the consult path fired. Production
    // per-node scalars live in `node::network_status` (RwLock global).

    /// A routing terminus consulted its neighbor host-advertisements for
    /// the target key before giving up (one increment per terminus, not
    /// per advertised host tried).
    pub fn record_terminal_consult_attempt() {
        GLOBAL_TERMINAL_CONSULT_ATTEMPTS.with(|c| c.set(c.get() + 1));
    }

    pub fn terminal_consult_attempts() -> u64 {
        GLOBAL_TERMINAL_CONSULT_ATTEMPTS.with(|c| c.get())
    }

    /// The consult found at least one advertised host to forward to
    /// (a candidate off the direct routing path).
    pub fn record_terminal_consult_hit() {
        GLOBAL_TERMINAL_CONSULT_HITS.with(|c| c.set(c.get() + 1));
    }

    pub fn terminal_consult_hits() -> u64 {
        GLOBAL_TERMINAL_CONSULT_HITS.with(|c| c.get())
    }

    /// A consult forward resolved the request to Found/Subscribed —
    /// a dead-end that the consult actually closed.
    pub fn record_terminal_consult_resolved_found() {
        GLOBAL_TERMINAL_CONSULT_RESOLVED_FOUND.with(|c| c.set(c.get() + 1));
    }

    pub fn terminal_consult_resolved_found() -> u64 {
        GLOBAL_TERMINAL_CONSULT_RESOLVED_FOUND.with(|c| c.get())
    }

    /// A consult ran but the request still ended NotFound (no advertised
    /// host, or every advertised host also failed).
    pub fn record_terminal_consult_still_not_found() {
        GLOBAL_TERMINAL_CONSULT_STILL_NOT_FOUND.with(|c| c.set(c.get() + 1));
    }

    pub fn terminal_consult_still_not_found() -> u64 {
        GLOBAL_TERMINAL_CONSULT_STILL_NOT_FOUND.with(|c| c.get())
    }

    // --- Summary-first PUT (#4642 step 3-bis): PUT-bytes-by-case falsifier ---
    //
    // Proves (or disproves) the byte-savings claim: how many originator PUTs
    // took the new-contract path (full state shipped, the pre-existing
    // behavior) versus the existing-mesh path (only a delta shipped via
    // `ProbeReconcile`), and how many bytes each path actually moved. Fed
    // from a single call site (`operations::put::op_ctx_task::
    // record_put_probe_outcome`) so this thread-local counter and the
    // per-node `node::network_status` dashboard counter never drift
    // relative to each other.

    /// Record the terminal outcome the client PUT driver published to its
    /// client. Fed from `put::op_ctx_task::deliver_outcome`, the single funnel
    /// every client PUT outcome passes through, so a simulation can assert what
    /// the client was TOLD (not just what the network ended up holding).
    pub fn record_client_put_outcome(success: bool) {
        if success {
            GLOBAL_CLIENT_PUT_SUCCESSES.with(|c| c.set(c.get() + 1));
        } else {
            GLOBAL_CLIENT_PUT_FAILURES.with(|c| c.set(c.get() + 1));
        }
    }

    /// Record a client PUT attempt known not to have left this node.
    pub fn record_put_undelivered_attempt() {
        GLOBAL_PUT_UNDELIVERED_ATTEMPTS.with(|c| c.set(c.get() + 1));
    }

    /// Record a client PUT moving on to its next candidate peer after a failed attempt.
    pub fn record_put_retry_advance() {
        GLOBAL_PUT_RETRY_ADVANCES.with(|c| c.set(c.get() + 1));
    }

    /// Record a client PUT asking the still-connected hop of its failed
    /// attempt once more, because no untried peer was left (#6592).
    pub fn record_put_live_hop_reask() {
        GLOBAL_PUT_LIVE_HOP_REASKS.with(|c| c.set(c.get() + 1));
    }

    /// Times a client PUT re-asked a still-connected hop since the last reset.
    pub fn put_live_hop_reasks() -> u64 {
        GLOBAL_PUT_LIVE_HOP_REASKS.with(|c| c.get())
    }

    /// Times a client PUT moved on to another candidate since the last reset.
    pub fn put_retry_advances() -> u64 {
        GLOBAL_PUT_RETRY_ADVANCES.with(|c| c.get())
    }

    /// Client PUT attempts known not to have left this node since the last reset.
    pub fn put_undelivered_attempts() -> u64 {
        GLOBAL_PUT_UNDELIVERED_ATTEMPTS.with(|c| c.get())
    }

    /// Client PUTs reported to the client as success since the last reset.
    pub fn client_put_successes() -> u64 {
        GLOBAL_CLIENT_PUT_SUCCESSES.with(|c| c.get())
    }

    /// Client PUTs reported to the client as failure since the last reset.
    pub fn client_put_failures() -> u64 {
        GLOBAL_CLIENT_PUT_FAILURES.with(|c| c.get())
    }

    /// Record a summary-first PUT probe that found no holder (genuinely new
    /// contract): `bytes` is the full-state payload size about to ship
    /// hop-by-hop via the existing `PutMsg::Request` path.
    pub fn record_put_probe_new_contract(bytes: u64) {
        GLOBAL_PUT_PROBE_NEW_CONTRACT_COUNT.with(|c| c.set(c.get() + 1));
        GLOBAL_PUT_PROBE_NEW_CONTRACT_BYTES.with(|c| c.set(c.get() + bytes));
    }

    pub fn put_probe_new_contract_sends() -> u64 {
        GLOBAL_PUT_PROBE_NEW_CONTRACT_COUNT.with(|c| c.get())
    }

    pub fn put_probe_new_contract_bytes() -> u64 {
        GLOBAL_PUT_PROBE_NEW_CONTRACT_BYTES.with(|c| c.get())
    }

    /// Record a summary-first PUT probe that found an existing holder:
    /// `bytes` is the `StateDelta` size shipped via `ProbeReconcile` (0 if
    /// the delta was empty — the holder's state was already logically
    /// equivalent to ours, so nothing was sent).
    pub fn record_put_probe_existing_mesh_delta(bytes: u64) {
        GLOBAL_PUT_PROBE_EXISTING_MESH_DELTA_COUNT.with(|c| c.set(c.get() + 1));
        GLOBAL_PUT_PROBE_EXISTING_MESH_DELTA_BYTES.with(|c| c.set(c.get() + bytes));
    }

    pub fn put_probe_existing_mesh_delta_sends() -> u64 {
        GLOBAL_PUT_PROBE_EXISTING_MESH_DELTA_COUNT.with(|c| c.get())
    }

    pub fn put_probe_existing_mesh_delta_bytes() -> u64 {
        GLOBAL_PUT_PROBE_EXISTING_MESH_DELTA_BYTES.with(|c| c.get())
    }

    /// Record a summary-first PUT that found a holder but shipped full state
    /// instead of a `ProbeReconcile`, because the delta was about as large
    /// as the state (#6675). The dashboard counts it in its new-contract
    /// bucket (full state shipped after the probe); these test counters keep
    /// it separate.
    pub fn record_put_probe_large_delta_full_state(bytes: u64) {
        GLOBAL_PUT_PROBE_LARGE_DELTA_FULL_STATE_COUNT.with(|c| c.set(c.get() + 1));
        GLOBAL_PUT_PROBE_LARGE_DELTA_FULL_STATE_BYTES.with(|c| c.set(c.get() + bytes));
    }

    pub fn put_probe_large_delta_full_state_sends() -> u64 {
        GLOBAL_PUT_PROBE_LARGE_DELTA_FULL_STATE_COUNT.with(|c| c.get())
    }

    pub fn put_probe_large_delta_full_state_bytes() -> u64 {
        GLOBAL_PUT_PROBE_LARGE_DELTA_FULL_STATE_BYTES.with(|c| c.get())
    }

    // === Hash-first summary exchange falsifiers (#4965) ===
    //
    // The claim under test is "the common case stops shipping summary bytes".
    // These counters are fed from the constructor functions that can build
    // these messages — `node::summaries_reply_in_form` (which applies the
    // chosen encoding, and which `node::summaries_reply_for_peer` delegates
    // to) and `node::full_summaries_message` (which every full-bytes path
    // routes through, including the `operations::update` helpers, which are
    // CALLERS rather than construction sites). So
    // `summary_full_bytes() == 0` means no summary byte was put on the wire by
    // any path, not merely by the one a test happened to exercise.
    // `no_uninstrumented_full_summaries_construction` pins that no production
    // site builds an `InterestMessage::Summaries` outside the constructor.

    /// A hash-first `SummaryDigests` message was emitted, advertising
    /// contracts without their summaries.
    pub fn record_summary_digest_msg() {
        GLOBAL_SUMMARY_DIGEST_MSGS.with(|c| c.set(c.get() + 1));
    }

    /// A full-bytes `Summaries` message was emitted: either the pre-floor
    /// fallback, or the answer to a `SummaryRequest`. `bytes` is the total
    /// summary payload it carries — the quantity hash-first exists to avoid.
    pub fn record_summary_full_msg(bytes: u64) {
        GLOBAL_SUMMARY_FULL_MSGS.with(|c| c.set(c.get() + 1));
        GLOBAL_SUMMARY_FULL_BYTES.with(|c| c.set(c.get() + bytes));
    }

    /// Observe the digest arm's local-summary cache size, keeping the peak.
    ///
    /// Records the RETENTION bound directly rather than through a proxy: the
    /// cache holds owned summary clones, so a peak proportional to the number
    /// of hashes a peer named — rather than to ONE hash's contract set — is
    /// the accumulation this is here to catch.
    pub fn note_summary_cache_size(len: usize) {
        GLOBAL_SUMMARY_CACHE_PEAK.with(|c| c.set(c.get().max(len as u64)));
    }

    pub fn summary_cache_peak() -> u64 {
        GLOBAL_SUMMARY_CACHE_PEAK.with(|c| c.get())
    }

    /// One advertised digest matched our own summary, settling that contract
    /// with zero summary bytes exchanged.
    ///
    /// `single_entry` splits by the SHAPE of the message the entry arrived in
    /// — see the module note on why that is the best available proxy for the
    /// send site.
    pub fn record_summary_digest_agreement(single_entry: bool) {
        if single_entry {
            GLOBAL_SUMMARY_AGREE_SINGLE.with(|c| c.set(c.get() + 1));
        } else {
            GLOBAL_SUMMARY_AGREE_MULTI.with(|c| c.set(c.get() + 1));
        }
    }

    /// A digest could NOT settle a contract, so its bytes must be requested.
    ///
    /// The denominator half of the agreement rate: without it, a low agreement
    /// COUNT and a low exchange VOLUME look identical, and the whole question
    /// (does the state-change-driven site agree less often than the heartbeat
    /// one?) is about a RATE.
    pub fn record_summary_digest_mismatch(single_entry: bool) {
        if single_entry {
            GLOBAL_SUMMARY_MISMATCH_SINGLE.with(|c| c.set(c.get() + 1));
        } else {
            GLOBAL_SUMMARY_MISMATCH_MULTI.with(|c| c.set(c.get() + 1));
        }
    }

    /// Agreements observed in SINGLE-entry `SummaryDigests` messages.
    ///
    /// Proxy for the state-change-driven send sites (proactive notification,
    /// rejection summary-back), which are single-entry by construction. This
    /// is the population #4861 makes us care about: the proactive site fires
    /// immediately after WE change state, so the receiver may not have applied
    /// the update yet and could disagree far more often than the fleet-wide
    /// 98.1% suggests — and every disagreement costs two extra messages on the
    /// axis that caused the storm.
    pub fn summary_digest_agreements_single() -> u64 {
        GLOBAL_SUMMARY_AGREE_SINGLE.with(|c| c.get())
    }

    /// Agreements observed in MULTI-entry `SummaryDigests` messages — the
    /// heartbeat / interest-churn replies.
    pub fn summary_digest_agreements_multi() -> u64 {
        GLOBAL_SUMMARY_AGREE_MULTI.with(|c| c.get())
    }

    pub fn summary_digest_mismatches_single() -> u64 {
        GLOBAL_SUMMARY_MISMATCH_SINGLE.with(|c| c.get())
    }

    pub fn summary_digest_mismatches_multi() -> u64 {
        GLOBAL_SUMMARY_MISMATCH_MULTI.with(|c| c.get())
    }

    /// Total agreements, both shapes.
    pub fn summary_digest_agreements() -> u64 {
        Self::summary_digest_agreements_single() + Self::summary_digest_agreements_multi()
    }

    /// A digest could not settle some contracts, so their bytes were
    /// requested. Non-zero means the mismatch path ran.
    pub fn record_summary_byte_request() {
        GLOBAL_SUMMARY_BYTE_REQUESTS.with(|c| c.set(c.get() + 1));
    }

    pub fn summary_digest_msgs() -> u64 {
        GLOBAL_SUMMARY_DIGEST_MSGS.with(|c| c.get())
    }

    pub fn summary_full_msgs() -> u64 {
        GLOBAL_SUMMARY_FULL_MSGS.with(|c| c.get())
    }

    pub fn summary_full_bytes() -> u64 {
        GLOBAL_SUMMARY_FULL_BYTES.with(|c| c.get())
    }

    pub fn summary_byte_requests() -> u64 {
        GLOBAL_SUMMARY_BYTE_REQUESTS.with(|c| c.get())
    }
}

/// Install the logger for a short-lived CLI subcommand: stderr only, at
/// `level`.
///
/// Separate from [`set_logger`] on purpose. `set_logger` serves the node, where
/// output MUST keep going to the rolling log files (`freenet service report`
/// collects them, and on Windows nothing captures stdout). Adding a "log to
/// stderr instead" flag to that path would put a switch capable of silently
/// disabling file logging on the node's only logging call — so the CLI gets its
/// own entry point rather than a shared, mis-settable one.
///
/// See `tracing::tracer::init_cli_stderr_tracer` for why stderr specifically
/// (#5244).
pub fn set_cli_logger(level: tracing::level_filters::LevelFilter) {
    #[cfg(feature = "trace")]
    {
        static CLI_LOGGER_SET: AtomicBool = AtomicBool::new(false);
        if CLI_LOGGER_SET
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::Release,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_err()
        {
            return;
        }

        // Best-effort: a CLI subcommand that cannot install a subscriber must
        // still do its job. Failing the update because logging could not start
        // would turn a diagnostics problem into an outage.
        if let Err(e) = crate::tracing::tracer::init_cli_stderr_tracer(level) {
            eprintln!("Warning: could not initialize logging for this command: {e}");
        }
    }
    #[cfg(not(feature = "trace"))]
    let _ = level;
}

pub fn set_logger(
    level: Option<tracing::level_filters::LevelFilter>,
    endpoint: Option<String>,
    log_dir: Option<&Path>,
) {
    #[cfg(feature = "trace")]
    {
        static LOGGER_SET: AtomicBool = AtomicBool::new(false);
        if LOGGER_SET
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::Release,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_err()
        {
            return;
        }

        crate::tracing::tracer::init_tracer(level, endpoint, log_dir)
            .expect("failed tracing initialization")
    }
}

/// Parse the remote gateway index, dropping an entry that does not deserialize
/// instead of rejecting the whole index.
///
/// The index is shared by every node, so a single malformed entry (a gateway
/// added without its `public_key`, say) would otherwise make every peer ignore
/// the update. The strict whole-document parse is tried first; the per-entry
/// fallback runs only for a document that is valid TOML with a `gateways`
/// array. A document-level failure (not TOML, or no `gateways` array) is still
/// an error, never swallowed into an empty list. (A hand-edited local
/// `gateways.toml` is deliberately NOT parsed this way: see
/// [`parse_gateways_toml`].)
fn parse_index_tolerating_bad_entries(content: &str, source: &str) -> anyhow::Result<Gateways> {
    let strict_error = match parse_gateways_toml(content, source) {
        Ok(gateways) => return Ok(gateways),
        Err(e) => e,
    };
    let table: toml::Table = toml::from_str(content)?;
    let Some(toml::Value::Array(entries)) = table.get("gateways") else {
        return Err(strict_error.into());
    };
    let mut gateways = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let mut single = toml::Table::new();
        single.insert("gateways".into(), toml::Value::Array(vec![entry.clone()]));
        let parsed = toml::to_string(&single)
            .map_err(anyhow::Error::from)
            .and_then(|doc| parse_gateways_toml(&doc, source).map_err(anyhow::Error::from));
        match parsed {
            Ok(mut one) => gateways.append(&mut one.gateways),
            // The address (when there is one) and position identify the entry;
            // the raw entry is not logged, so a bad one cannot flood the log.
            Err(error) => tracing::warn!(
                entry_index = index,
                address = %entry
                    .get("address")
                    .map(|a| a.to_string())
                    .unwrap_or_else(|| "<none>".to_string()),
                error = %error,
                "Skipping malformed gateway entry in the remote index"
            ),
        }
    }
    Ok(Gateways { gateways })
}

/// Why fetching one index gateway's key failed. The two are logged apart: a
/// local disk problem is the operator's to fix, a bad remote key is not.
enum IndexKeyError {
    /// The key could not be fetched, or what was served is not a usable key.
    Unusable(anyhow::Error),
    /// The key was fetched and is valid but could not be stored locally.
    LocalWrite(anyhow::Error),
}

/// A key file already in `pub_keys_dir` for this gateway that holds a valid
/// X25519 key, from an earlier successful fetch.
fn cached_gateway_key(gateway: &GatewayConfig, pub_keys_dir: &Path) -> Option<PathBuf> {
    let path = pub_keys_dir.join(gateway.public_key_path.file_name()?);
    let content = fs::read_to_string(&path).ok()?;
    TransportPublicKey::from_text(&content)
        .is_ok()
        .then_some(path)
}

/// Fetch one index gateway's public key into `pub_keys_dir` and return the
/// local path. The body is validated BEFORE it is written, so a bad response
/// can never overwrite a good cached key of the same name.
async fn fetch_index_gateway_key(
    client: &reqwest::Client,
    base_url: &reqwest::Url,
    gateway: &GatewayConfig,
    pub_keys_dir: &Path,
) -> Result<PathBuf, IndexKeyError> {
    use IndexKeyError::{LocalWrite, Unusable};
    let public_key_url = base_url
        .join(&gateway.public_key_path.to_string_lossy())
        .map_err(|e| Unusable(e.into()))?;
    let content = async {
        client
            .get(public_key_url)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await
    }
    .await
    .map_err(|e| Unusable(e.into()))?;
    let file_name = gateway
        .public_key_path
        .file_name()
        .ok_or_else(|| Unusable(anyhow::anyhow!("Invalid public key path")))?;

    // Validate the public key (X25519, 32 bytes, hex or base58)
    let text = std::str::from_utf8(&content)
        .map_err(|_| Unusable(anyhow::anyhow!("public key is not valid UTF-8")))?
        .trim();
    // Legacy RSA PEM keys are not usable; the gateway needs to move to X25519.
    if text.starts_with("-----BEGIN") {
        return Err(Unusable(anyhow::anyhow!(
            "legacy RSA PEM public key format; gateway needs to be updated to X25519"
        )));
    }
    let key = TransportPublicKey::from_text(text).map_err(|e| Unusable(e.into()))?;

    // Cached as hex whatever the index served: a release before base58
    // support (crash-loop rollback can reinstall one) reads this cache and
    // understands only hex.
    let local_path = pub_keys_dir.join(file_name);
    fs::write(&local_path, hex::encode(key.as_bytes())).map_err(|e| {
        LocalWrite(
            anyhow::Error::new(e)
                .context(format!("failed writing gateway pubkey to {local_path:?}")),
        )
    })?;
    Ok(local_path)
}

/// What [`load_gateways_from_index`] found.
struct IndexLoad {
    /// Gateways whose key is usable locally.
    gateways: Gateways,
    /// Index entries skipped because no usable key could be obtained for them,
    /// with the index's own key path. The caller uses these to keep a cached
    /// entry for the same address rather than shrink the cache.
    unusable: Vec<GatewayConfig>,
}

/// Maximum number of key fetches in flight at once. Each has its own 30 s HTTP
/// timeout, so an index of up to this many gateways costs at most one timeout
/// in the worst case instead of one per gateway.
const INDEX_KEY_FETCH_CONCURRENCY: usize = 8;

async fn load_gateways_from_index(url: &str, pub_keys_dir: &Path) -> anyhow::Result<IndexLoad> {
    use futures::StreamExt;

    // Use an explicit timeout so the node doesn't hang indefinitely when the
    // network is unavailable (e.g., immediately after a Windows restart before
    // the network stack is ready). See #3716, #3717.
    let client = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(30))
        .build()?;

    let response = client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    // Name the remote index, not a local file: a duplicate spelling published
    // there would otherwise have every node on the network tell its operator to
    // go edit an innocent gateways.toml, on every boot.
    let mut gateways: Gateways = parse_index_tolerating_bad_entries(&response, url)?;
    let mut base_url = reqwest::Url::parse(url)?;
    base_url.set_path("");

    // One gateway whose key cannot be fetched or validated (a 404 for a gateway
    // the index lists before its key is served, a truncated body, a timeout)
    // must not fail the whole load: every peer would then keep its stale cache,
    // so a single bad entry would block the update for the entire network. Each
    // entry is resolved on its own. If its fetch fails but an earlier fetch left
    // a valid key file, that key is reused; otherwise just that entry is skipped.
    let resolved = futures::stream::iter(std::mem::take(&mut gateways.gateways))
        .map(|mut gateway| {
            let (client, base_url) = (&client, &base_url);
            async move {
                gateway.location = None; // always ignore any location from files if set, it should be derived from IP
                match fetch_index_gateway_key(client, base_url, &gateway, pub_keys_dir).await {
                    Ok(local_path) => Ok((gateway, local_path)),
                    Err(error) => {
                        let (what, error) = match error {
                            IndexKeyError::Unusable(e) => (
                                "Gateway key from the remote index could not be fetched or is invalid",
                                e,
                            ),
                            IndexKeyError::LocalWrite(e) => (
                                "Could not store a fetched gateway key on the local disk",
                                e,
                            ),
                        };
                        tracing::warn!(
                            address = ?gateway.address,
                            public_key_path = ?gateway.public_key_path,
                            error = %format!("{error:#}"),
                            "{what}"
                        );
                        match cached_gateway_key(&gateway, pub_keys_dir) {
                            Some(local_path) => {
                                tracing::warn!(
                                    address = ?gateway.address,
                                    cached_key = ?local_path,
                                    "Using the previously cached key for this gateway"
                                );
                                Ok((gateway, local_path))
                            }
                            None => {
                                tracing::warn!(
                                    address = ?gateway.address,
                                    "Skipping gateway from the remote index: no usable key"
                                );
                                Err(gateway)
                            }
                        }
                    }
                }
            }
        })
        .buffered(INDEX_KEY_FETCH_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;

    let mut valid_gateways = Vec::with_capacity(resolved.len());
    let mut unusable = Vec::new();
    for outcome in resolved {
        match outcome {
            Ok((mut gateway, local_path)) => {
                gateway.public_key_path = local_path;
                valid_gateways.push(gateway);
            }
            Err(gateway) => unusable.push(gateway),
        }
    }

    gateways.gateways = valid_gateways;
    Ok(IndexLoad { gateways, unusable })
}

/// Keep, in the set that will replace and be saved over the local cache, the
/// cached entry for every address the index listed but whose key was unusable
/// this time (a transient timeout, or a key not deployed yet).
///
/// Without this a partial index would shrink the cache: a gateway that is fine
/// but whose key host hiccuped once would be dropped from `gateways.toml`.
/// Only applies when at least one index gateway was usable; if none was, the
/// caller falls back to the cache (and the compiled-in list) as a whole.
fn keep_cached_entries_for_unusable(
    mut loaded: Gateways,
    unusable: &[GatewayConfig],
    cache: &[GatewayConfig],
) -> Gateways {
    if loaded.gateways.is_empty() {
        return loaded;
    }
    for entry in unusable {
        if loaded.gateways.iter().any(|g| g.address == entry.address) {
            continue;
        }
        if let Some(cached) = cache.iter().find(|c| c.address == entry.address) {
            tracing::warn!(
                address = ?entry.address,
                "Keeping the locally cached entry for a gateway whose key the \
                 remote index did not provide this time"
            );
            loaded.gateways.push(cached.clone());
        }
    }
    loaded
}

/// Test-only: build a `ConfigArgs` rooted at `dir` in the given mode, ready to
/// `build()` into a real `Config` whose data dir is `dir`.
///
/// Lives at module level rather than inside `mod tests` so the event-log tests
/// in `tracing::aof` and `node` can share one definition of "a config that
/// builds" with the `#[cfg(test)]` config tests here — the three modules must
/// agree on the shape or they stop testing the same thing.
#[cfg(test)]
pub(crate) fn event_log_test_args(dir: &std::path::Path, mode: OperationMode) -> ConfigArgs {
    ConfigArgs {
        mode: Some(mode),
        // A non-gateway network node with no gateways is rejected by
        // `build()`, so the network-mode cases build as a gateway. That is
        // the realistic shape anyway: a gateway IS a network-mode node, and
        // it is exactly the kind of node we operate and want the log on.
        network_api: {
            let is_network = matches!(mode, OperationMode::Network);
            NetworkArgs {
                is_gateway: is_network,
                // A gateway must declare a public address.
                public_address: is_network.then(|| "203.0.113.1".parse().unwrap()),
                public_port: is_network.then_some(31337),
                skip_load_from_network: true,
                ..Default::default()
            }
        },
        config_paths: ConfigPathsArgs {
            config_dir: Some(dir.to_path_buf()),
            data_dir: Some(dir.to_path_buf()),
            log_dir: Some(dir.to_path_buf()),
        },
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use httptest::{Expectation, Server, matchers::*, responders::*};

    /// #6823: a global tracing subscriber writes to stdout or stderr directly,
    /// which libtest's output capture does not intercept. Installed from a lib
    /// test, it turns on DEBUG output for every test that runs after it in the
    /// same process: one `set_logger(None, None, None)` in a #6721 simulation
    /// test made `cargo test -p freenet --lib` write about 12 GB. CI's nextest
    /// runs each test in its own process, so it never sees this. A test that
    /// needs log output uses `test_utils::TestLogger`, which is scoped to the
    /// test.
    ///
    /// Every way into a global install is checked: the two public entry points
    /// (callable only from `src/bin/`), the tracer functions behind them
    /// (callable only from those entry points in this file), and the
    /// `set_global_default` calls inside the tracer. Definitions, comments and
    /// string literals (this module's source-scrape tests name the functions)
    /// do not count.
    #[test]
    fn global_logger_is_installed_only_by_binary_entry_points() {
        use std::path::{Path, PathBuf};

        fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("read src dir") {
                let path = entry.expect("dir entry").path();
                if path.is_dir() {
                    walk(&path, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push(path);
                }
            }
        }

        /// The source with comments removed and string and char literal
        /// contents blanked, keeping line breaks so line numbers still match.
        fn code_only(src: &str) -> String {
            let c: Vec<char> = src.chars().collect();
            let mut out = String::with_capacity(src.len());
            let mut i = 0;
            while i < c.len() {
                let ch = c[i];
                let next = c.get(i + 1).copied();
                if ch == '/' && next == Some('/') {
                    while i < c.len() && c[i] != '\n' {
                        i += 1;
                    }
                } else if ch == '/' && next == Some('*') {
                    // Rust block comments nest.
                    i += 2;
                    let mut depth = 1;
                    while i < c.len() && depth > 0 {
                        if c[i] == '/' && c.get(i + 1) == Some(&'*') {
                            depth += 1;
                            i += 2;
                        } else if c[i] == '*' && c.get(i + 1) == Some(&'/') {
                            depth -= 1;
                            i += 2;
                        } else {
                            if c[i] == '\n' {
                                out.push('\n');
                            }
                            i += 1;
                        }
                    }
                } else if ch == 'r' && matches!(next, Some('"') | Some('#')) {
                    let mut j = i + 1;
                    let mut hashes = 0;
                    while c.get(j) == Some(&'#') {
                        hashes += 1;
                        j += 1;
                    }
                    if c.get(j) != Some(&'"') {
                        out.push(ch);
                        i += 1;
                        continue;
                    }
                    i = j + 1;
                    out.push('"');
                    while i < c.len() {
                        if c[i] == '"' && (1..=hashes).all(|k| c.get(i + k) == Some(&'#')) {
                            i += 1 + hashes;
                            break;
                        }
                        if c[i] == '\n' {
                            out.push('\n');
                        }
                        i += 1;
                    }
                    out.push('"');
                } else if ch == '"' {
                    i += 1;
                    out.push('"');
                    while i < c.len() && c[i] != '"' {
                        if c[i] == '\\' {
                            // Skip the escaped character, but keep a line
                            // break (a `\` line continuation) so line
                            // numbers stay right.
                            i += 1;
                        }
                        if c.get(i) == Some(&'\n') {
                            out.push('\n');
                        }
                        i += 1;
                    }
                    i += 1;
                    out.push('"');
                } else if ch == '\'' && next == Some('\\') {
                    // An escaped char literal such as '\'' or '\n': skip the
                    // quote, the backslash and the escaped character, then
                    // scan to the closing quote.
                    i += 3;
                    while i < c.len() && c[i] != '\'' {
                        i += 1;
                    }
                    i += 1;
                    out.push_str("' '");
                } else if ch == '\'' && c.get(i + 2) == Some(&'\'') {
                    // A plain char literal such as '"'; a lifetime has no
                    // closing quote two characters on.
                    i += 3;
                    out.push_str("' '");
                } else {
                    out.push(ch);
                    i += 1;
                }
            }
            out
        }

        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let bin = src.join("bin");
        let config = src.join("config.rs");
        let tracer = src.join("tracing").join("tracer.rs");
        // (call, the one file outside src/bin/ allowed to make it)
        let checked: [(&str, Option<&Path>); 5] = [
            ("set_logger(", None),
            ("set_cli_logger(", None),
            ("init_tracer(", Some(&config)),
            ("init_cli_stderr_tracer(", Some(&config)),
            ("set_global_default(", Some(&tracer)),
        ];
        let mut files = Vec::new();
        walk(&src, &mut files);
        assert!(
            files.len() > 100,
            "walked only {} files under {}; the scan is not seeing the crate",
            files.len(),
            src.display()
        );
        let mut offenders = Vec::new();
        for file in files.iter().filter(|f| !f.starts_with(&bin)) {
            let text = std::fs::read_to_string(file).expect("read source file");
            for (i, line) in code_only(&text).lines().enumerate() {
                for (call, allowed_in) in checked {
                    let Some(at) = line.find(call) else { continue };
                    let before = line[..at].trim_end();
                    let is_definition = before.ends_with("fn");
                    if is_definition || allowed_in.is_some_and(|f| f == file.as_path()) {
                        continue;
                    }
                    offenders.push(format!("{}:{}: {}", file.display(), i + 1, line.trim()));
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "a global tracing subscriber may only be installed from src/bin/ (through \
             config::set_logger / set_cli_logger); use test_utils::TestLogger in tests \
             (#6823):\n{}",
            offenders.join("\n")
        );

        // The scrubber must not hide a real call: a negative control.
        let control = "let u = \"http://x\"; set_logger(None, None, None); // set_logger(\n\
                       /* set_logger( */ let s = \"set_logger(\"; let q = '\"'; let e = '\\''; set_logger(\n\
                       let r = r#\"set_logger(\"#; /* a /* set_logger( */ set_logger( */ fn x<'a>() {}\n";
        let scrubbed = code_only(control);
        assert_eq!(
            scrubbed.match_indices("set_logger(").count(),
            2,
            "code_only should keep exactly the two real calls in: {scrubbed}"
        );
        // Offender line numbers come from the scrubbed text, so it must keep
        // every line break, including one inside a string that ends a line
        // with a `\` continuation and one inside a block comment.
        let multiline = "let a = \"one \\\n two\";\n/* x\n y */\nset_logger(\n";
        assert_eq!(
            code_only(multiline).lines().count(),
            multiline.lines().count(),
            "code_only dropped a line break, so reported line numbers would be wrong"
        );
    }

    use std::collections::BTreeSet;

    use crate::node::NodeConfig;
    use crate::transport::TransportKeypair;

    use super::*;

    /// A test's `freenet-{id}` data dir is private to this process. The ids
    /// are fixed strings and `default_dirs` deletes an existing dir of that
    /// name, so a dir in a root shared with other processes was deleted by
    /// any other process running the same test, failing this one with
    /// `build Config: No such file or directory`. The dir another process
    /// holds at the old shared location must survive. The id is unique
    /// beyond the pid, so concurrent runs of this test (including ones with
    /// the same pid in another pid namespace) do not share `shared` either.
    #[test]
    fn default_temp_dir_is_private_to_the_process() {
        let pid = std::process::id();
        let id = format!(
            "default-dir-isolation-{pid}-{}",
            test_temp_root::random_u64()
        );
        let shared = std::env::temp_dir().join(format!("freenet-{id}"));
        fs::create_dir_all(shared.join("db")).unwrap();

        let Either::Right(dir) = ConfigPathsArgs::default_dirs(Some(&id)).unwrap() else {
            panic!("an id must resolve to a temp dir");
        };

        let survived = shared.join("db").exists();
        let _cleanup = fs::remove_dir_all(&shared);
        assert!(
            survived,
            "another process's dir at the shared path was deleted"
        );
        let root = dir.parent().expect("data dir has a parent");
        assert_eq!(root.parent(), Some(std::env::temp_dir().as_path()));
        let name = root.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let own = format!("freenet-test-{pid}");
        assert!(
            name == own || name.starts_with(&format!("{own}-")),
            "data dir root {root:?} is not private to pid {pid}"
        );
    }

    /// The sweep removes only a root whose owner lock nobody holds. A live
    /// owner, a root still being created (no lock file yet), a symlink and an
    /// unrelated name must all survive; a dead sweeper's tombstone is removed.
    #[cfg(unix)]
    #[test]
    fn stale_test_root_sweep_spares_live_and_foreign_entries() {
        use test_temp_root::{LOCK, PREFIX, TOMBSTONE_PREFIX, sweep, unix};

        let tmp = tempfile::tempdir().unwrap();
        let mk = |name: &str, lock: bool| {
            let root = tmp.path().join(name);
            fs::create_dir_all(root.join("freenet-x/db")).unwrap();
            if lock {
                fs::write(root.join(LOCK), b"").unwrap();
            }
            root
        };
        let stale = mk(&format!("{PREFIX}4000000001"), true);
        let live = mk(&format!("{PREFIX}4000000002-1"), true);
        let creating = mk(&format!("{PREFIX}4000000003"), false);
        let unrelated = mk(&format!("{PREFIX}abc"), true);
        let tombstone = mk(&format!("{TOMBSTONE_PREFIX}1-2"), false);
        let odd_tombstone = mk(&format!("{TOMBSTONE_PREFIX}1-2-3"), false);
        let odd_root = mk(&format!("{PREFIX}1--2"), true);
        let target = mk("not-a-test-root", true);
        let link = tmp.path().join(format!("{PREFIX}4000000004"));
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let _held = unix::try_lock_existing(&live).expect("lock the live root");
        sweep(tmp.path(), std::time::SystemTime::now());

        assert!(!stale.exists(), "unlocked root was not swept");
        assert!(!tombstone.exists(), "leftover tombstone was not removed");
        assert!(live.join("freenet-x/db").exists(), "live root was swept");
        assert!(
            creating.join("freenet-x/db").exists(),
            "lockless root was swept"
        );
        assert!(unrelated.exists(), "non-matching name was swept");
        assert!(odd_tombstone.exists(), "malformed tombstone name was swept");
        assert!(odd_root.exists(), "malformed root name was swept");
        assert!(link.symlink_metadata().is_ok(), "symlink was removed");
        let leftovers: Vec<_> = fs::read_dir(tmp.path())
            .unwrap()
            .flatten()
            .filter(|e| test_temp_root::is_tombstone_name(&e.file_name().to_string_lossy()))
            .collect();
        assert!(leftovers.is_empty(), "reap left a tombstone: {leftovers:?}");
    }

    /// The type and owner checks the sweep relies on: a symlink to a dir
    /// this user owns, a regular file, and a dir owned by another user are
    /// all rejected.
    #[cfg(unix)]
    #[test]
    fn sweep_owner_check_rejects_symlinks_files_and_foreign_dirs() {
        use test_temp_root::unix::owned_by_me;

        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("d");
        fs::create_dir(&dir).unwrap();
        let link = tmp.path().join("l");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        let file = tmp.path().join("f");
        fs::write(&file, b"").unwrap();

        assert!(owned_by_me(&dir));
        assert!(!owned_by_me(&link), "symlink accepted");
        assert!(!owned_by_me(&file), "regular file accepted");
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } != 0 {
            assert!(!owned_by_me(Path::new("/")), "root-owned dir accepted");
        }
    }

    /// A lock file replaced after it was opened must not count as held:
    /// otherwise a sweeper could lock a stale inode and delete a root a new
    /// owner holds through the replacement.
    #[cfg(unix)]
    #[test]
    fn lock_on_a_replaced_lock_file_is_rejected() {
        use test_temp_root::{LOCK, unix};

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("r");
        fs::create_dir(&root).unwrap();
        fs::write(root.join(LOCK), b"").unwrap();
        let stale = unix::open_lock(&root, false).unwrap();
        fs::remove_file(root.join(LOCK)).unwrap();
        fs::write(root.join(LOCK), b"").unwrap();

        assert!(unix::lock_if_current(&root, stale).is_none());
        assert!(unix::try_lock_existing(&root).is_some());
    }

    /// While a sweeper reaps a dead root, a process claiming the same name
    /// must end up with a fresh, intact, locked root: the sweeper renames
    /// the root away before deleting anything.
    #[cfg(unix)]
    #[test]
    fn reap_renames_before_removing_so_a_concurrent_claim_survives() {
        use test_temp_root::{LOCK, reap, unix};

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("freenet-test-4000000005");
        fs::create_dir_all(root.join("old")).unwrap();
        fs::write(root.join(LOCK), b"").unwrap();
        let lock = unix::try_lock_existing(&root).unwrap();

        let mut claimed = false;
        reap(tmp.path(), &root, lock, || {
            claimed = unix::try_own(&root).is_ok();
            fs::create_dir_all(root.join("new")).unwrap();
        })
        .unwrap();

        assert!(claimed, "claimer could not take the name during the reap");
        assert!(
            root.join("new").exists(),
            "the new owner's data was deleted"
        );
        assert!(!root.join("old").exists());
        assert!(root.join(LOCK).exists(), "the new owner's lock was deleted");
        assert!(
            unix::try_lock_existing(&root).is_none(),
            "the new owner's root is not locked"
        );
    }

    /// A root adopted from a dead owner with the same name starts empty,
    /// apart from its lock file.
    #[cfg(unix)]
    #[test]
    fn adopted_root_is_emptied_before_reuse() {
        use test_temp_root::{LOCK, unix};

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("r");
        fs::create_dir_all(root.join("freenet-old/db")).unwrap();
        fs::write(root.join("stray"), b"x").unwrap();
        fs::write(root.join(LOCK), b"").unwrap();

        assert!(unix::try_own(&root).is_ok());
        let left: Vec<_> = fs::read_dir(&root)
            .unwrap()
            .flatten()
            .map(|e| e.file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from(LOCK)]);
    }

    /// A root whose name is already held by a live process is not shared:
    /// `claim` moves on to another name, each claimed root is locked, and
    /// once the sequential names are exhausted the random fallback is still
    /// a locked root the sweep recognises.
    #[cfg(unix)]
    #[test]
    fn claim_never_shares_a_held_root() {
        use test_temp_root::{SEQUENTIAL_NAMES, claim, is_root_name, unix};

        let tmp = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..=SEQUENTIAL_NAMES).map(|_| claim(tmp.path())).collect();
        let distinct: std::collections::HashSet<_> = roots.iter().collect();
        assert_eq!(distinct.len(), roots.len(), "a root was handed out twice");
        for root in &roots {
            assert!(
                unix::try_lock_existing(root).is_none(),
                "{root:?} is not locked"
            );
            let name = root.file_name().and_then(|n| n.to_str()).unwrap();
            assert!(is_root_name(name), "{name} would never be swept");
        }
        // The 65th root must come from the random fallback, not a
        // sequential name. A random u64 is <= SEQUENTIAL_NAMES with
        // probability ~65/2^64.
        let pid = std::process::id();
        let last = roots.last().unwrap().file_name().unwrap().to_str().unwrap();
        let suffix: u64 = last
            .strip_prefix(&format!("freenet-test-{pid}-"))
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| panic!("unexpected fallback name {last}"));
        assert!(
            suffix > u64::from(SEQUENTIAL_NAMES),
            "fallback {last} is a sequential name"
        );
    }

    /// The sweep only deletes names `claim` and `reap` can produce.
    #[test]
    fn test_temp_root_name_grammar() {
        use test_temp_root::is_root_name;
        for ok in ["freenet-test-1", "freenet-test-123", "freenet-test-123-4"] {
            assert!(is_root_name(ok), "{ok} rejected");
        }
        for bad in [
            "freenet-test-",
            "freenet-test--1",
            "freenet-test-1-",
            "freenet-test-1--2",
            "freenet-test-1-2-3",
            "freenet-test-1a",
            "freenet-test-abc",
            "freenet-test-run-20261025-101010",
            "freenet-1",
            "xfreenet-test-1",
        ] {
            assert!(!is_root_name(bad), "{bad} accepted");
        }
        #[cfg(unix)]
        {
            use test_temp_root::is_tombstone_name;
            assert!(is_tombstone_name(".freenet-test-reap-12-34"));
            for bad in [
                ".freenet-test-reap-12",
                ".freenet-test-reap-12-",
                ".freenet-test-reap-12--34",
                ".freenet-test-reap-1-2-3",
                ".freenet-test-reap-1-x",
                "freenet-test-reap-1-2",
            ] {
                assert!(!is_tombstone_name(bad), "{bad} accepted");
            }
        }
    }

    /// Backdate a directory's mtime by `age`.
    fn set_age(dir: &Path, age: std::time::Duration) {
        let mtime = std::time::SystemTime::now() - age;
        File::open(dir).unwrap().set_modified(mtime).unwrap();
    }

    /// A lockless root (its owner died between mkdir and flock, or a partial
    /// removal took its lock file) is reaped once older than
    /// LOCKLESS_ROOT_MAX_AGE; a fresh lockless root and an aged root whose
    /// lock is held are kept.
    #[cfg(unix)]
    #[test]
    fn aged_lockless_test_root_is_reaped() {
        use test_temp_root::{LOCK, LOCKLESS_ROOT_MAX_AGE, PREFIX, sweep, unix};

        let tmp = tempfile::tempdir().unwrap();
        let old = LOCKLESS_ROOT_MAX_AGE + std::time::Duration::from_secs(3600);
        let mk = |name: &str| {
            let root = tmp.path().join(name);
            fs::create_dir_all(root.join("freenet-x/db")).unwrap();
            root
        };
        let aged = mk(&format!("{PREFIX}4000000011"));
        let fresh = mk(&format!("{PREFIX}4000000012"));
        let held = mk(&format!("{PREFIX}4000000013"));
        fs::write(held.join(LOCK), b"").unwrap();
        let _held_lock = unix::try_lock_existing(&held).expect("lock the live root");
        set_age(&aged, old);
        set_age(&held, old);

        sweep(tmp.path(), std::time::SystemTime::now());

        assert!(!aged.exists(), "aged lockless root was not reaped");
        assert!(
            fresh.join("freenet-x/db").exists(),
            "fresh lockless root was reaped"
        );
        assert!(
            held.join("freenet-x/db").exists(),
            "aged root with a held lock was reaped"
        );
    }

    /// The non-unix sweep: aged roots of the right name are removed; this
    /// process's own root, fresh roots and other names are kept.
    #[test]
    fn non_unix_age_sweep_spares_own_fresh_and_foreign_roots() {
        use test_temp_root::{LOCKLESS_ROOT_MAX_AGE, PREFIX, sweep_aged_roots};

        let tmp = tempfile::tempdir().unwrap();
        let old = LOCKLESS_ROOT_MAX_AGE + std::time::Duration::from_secs(3600);
        let mk = |name: &str, aged: bool| {
            let root = tmp.path().join(name);
            fs::create_dir_all(root.join("db")).unwrap();
            if aged {
                set_age(&root, old);
            }
            root
        };
        let stale = mk(&format!("{PREFIX}4000000021"), true);
        let own = mk(&format!("{PREFIX}4000000022"), true);
        let fresh = mk(&format!("{PREFIX}4000000023"), false);
        let foreign = mk(&format!("{PREFIX}run-1"), true);

        sweep_aged_roots(tmp.path(), &own, std::time::SystemTime::now());

        assert!(!stale.exists(), "aged root was not removed");
        assert!(own.join("db").exists(), "own root was removed");
        assert!(fresh.join("db").exists(), "fresh root was removed");
        assert!(foreign.join("db").exists(), "non-matching name was removed");
    }

    /// The pool size is the multiplier in every per-worker memory budget
    /// (#5268 defect 3), so its clamp boundaries are load-bearing, not cosmetic:
    /// the divisor the budgets use and the count the pool actually creates come
    /// from this one function, and a mismatch between them WAS the defect.
    ///
    /// Exercised through the pure `resolve_pool_size` rather than the env-reading
    /// wrapper: `FREENET_RUNTIME_POOL_SIZE` is process-global, so a test that set
    /// it would race every other test in the binary.
    #[test]
    fn runtime_pool_size_clamps_cores_and_override() {
        let size = |cores, over| resolve_pool_size(cores, over).get();

        // One core is reserved for the event loop and OS scheduling.
        assert_eq!(size(Some(20), None), 16, "capped at MAX");
        assert_eq!(size(Some(17), None), 16, "exactly at MAX after the reserve");
        assert_eq!(size(Some(8), None), 7);
        assert_eq!(size(Some(2), None), 1, "vega's shape: 2 cores -> 1 worker");
        // Never zero, however few cores are reported.
        assert_eq!(size(Some(1), None), 1);
        assert_eq!(size(Some(0), None), 1);
        // Unknown parallelism falls back to a 4-core assumption.
        assert_eq!(size(None, None), 3);

        // The override wins, and is clamped the same way — a hostile or fat-
        // fingered value must not multiply the per-worker budgets past MAX.
        assert_eq!(size(Some(20), Some(1)), 1);
        assert_eq!(size(Some(2), Some(16)), 16);
        assert_eq!(size(Some(2), Some(9_999)), 16);
        assert_eq!(size(Some(20), Some(0)), 1, "zero clamps up, never panics");
    }

    // ---------------------------------------------------------------------
    // #5124 — `config.toml` key convention.
    //
    // Keys in `config.toml` mix hyphens and underscores with no pattern
    // distinguishing them (`total-bandwidth-limit` and `bandwidth_limit` sit
    // adjacent in the same file), so a setting nobody can spell is a setting
    // nobody can use. Step 1 makes every key in `config.toml` accept its
    // kebab-case spelling, so either guess works — plus the two keys in
    // `gateways.toml` with the same history, `public_key` and the nested
    // `host_address`.
    // Emitting one consistent spelling is step 2 (#5130) — see
    // `emitted_config_toml_keys_keep_their_released_spelling` for why the two
    // cannot land together.
    //
    // A wholly unknown key is still ignored in silence; that is #5131.
    // ---------------------------------------------------------------------

    /// A `config.toml` in the exact spelling releases write, with every
    /// optional key set to a value distinct from its default — so a key that
    /// fails to bind shows up as a wrong value rather than a coincidental
    /// match against a default.
    const RELEASED_CONFIG_TOML: &str = r#"
mode = "network"
network-address = "0.0.0.0"
network-port = 31338
public_network_address = "203.0.113.7"
public_port = 31339
bandwidth_limit = 3000001
total_bandwidth_limit = 2000002
min_bandwidth_per_connection = 250003
blocked_addresses = ["198.51.100.9:1234"]
event_loop_channel_capacity = 4096
transient-budget = 1024
transient-ttl-secs = 45
min-number-of-connections = 25
max-number-of-connections = 200
streaming-threshold = 65537
ledbat-min-ssthresh = 102401
congestion-control = "bbr"
bbr-startup-rate = 12345678
quic-max-paths = 7
quic-data-percent = 7
quic-floor-gate-percent = 7
skip_load_from_network = true
ws-api-address = "127.0.0.1"
ws-api-port = 7510
token-ttl-seconds = 86401
token-cleanup-interval-seconds = 301
allowed-host = ["example.invalid"]
allowed-source-cidrs = ["100.64.0.0/10"]
hosted-mode = true
per-user-op-rate-limit = 11
per-user-op-burst = 101
per-user-export-min-interval-secs = 12
hosted-max-active-users = 13
transport_keypair = "/tmp/freenet-5124/secrets/transport_keypair"
nonce = "/tmp/freenet-5124/secrets/nonce"
cipher = "/tmp/freenet-5124/secrets/delegate_cipher"
log_level = "debug"
contracts_dir = "/tmp/freenet-5124/contracts"
delegates_dir = "/tmp/freenet-5124/delegates"
secrets_dir = "/tmp/freenet-5124/secrets"
db_dir = "/tmp/freenet-5124/db"
event_log = "/tmp/freenet-5124/_EVENT_LOG"
data_dir = "/tmp/freenet-5124"
config_dir = "/tmp/freenet-5124/config"
log_dir = "/tmp/freenet-5124/logs"
wasmtime_cache_dir = "/tmp/freenet-5124/wasmtime-cache"
is_gateway = true
location = 0.25
max_blocking_threads = 17
max-hosting-storage = 12345678
hosting-disk-pct = 0.25
max-hosting-disk = 23456789
per-user-secret-quota = 4194305
per-user-inactive-ttl = 2592001
inactive-user-sweep-interval = 3601
module-cache-budget-bytes = 4294967296
compile-isolation = "dry-run"
enable-event-log = true
telemetry-enabled = true
telemetry-endpoint = "http://127.0.0.1:14318"
transport-snapshot-interval-secs = 31
reference-ping-enabled = true
iface-tx-enabled = true
shutdown-drain-secs = 42
"#;

    /// [`RELEASED_CONFIG_TOML`] with every underscored key rewritten to its
    /// kebab-case spelling, taken from [`CONFIG_KEY_SPELLINGS`].
    ///
    /// Derived from the production table rather than a second copy of it: three
    /// hand-maintained encodings of one fact (the serde attributes, this, and
    /// the table) is one too many, and review proved a key dropped from the
    /// test-side copy was caught by nothing. Asserts each rewrite fires, so a
    /// typo cannot quietly reduce this to a copy of the released document.
    fn kebab_config_toml() -> String {
        let mut doc = RELEASED_CONFIG_TOML.to_string();
        for (underscored, kebab) in CONFIG_KEY_SPELLINGS.iter().map(|g| (g[0], g[1])) {
            let from = format!("\n{underscored} = ");
            let to = format!("\n{kebab} = ");
            assert!(
                doc.contains(&from),
                "RELEASED_CONFIG_TOML is missing the `{underscored}` key that \
                 CONFIG_KEY_SPELLINGS pairs with `{kebab}`"
            );
            assert_ne!(from, to, "group `{underscored}` rewrites to itself");
            doc = doc.replace(&from, &to);
        }
        assert_ne!(
            doc, RELEASED_CONFIG_TOML,
            "the kebab fixture is a byte copy of the released one, so every \
             test built on it is vacuous"
        );
        doc
    }

    /// The value every renamed key carries, asserted
    /// against a parsed `Config`.
    ///
    /// Shared by the released-spelling and kebab-spelling tests so both are
    /// held to the same explicit expectation. Comparing the two parses against
    /// each OTHER is not enough on its own: if a key were ignored under BOTH
    /// spellings, both would fall back to the same default and the comparison
    /// would pass while the setting did nothing.
    fn assert_seeded_values_bound(cfg: &Config) {
        assert_seeded_values_bound_except_secrets(cfg);
        assert_eq!(
            cfg.secrets.transport_keypair_path.as_deref(),
            Some(Path::new("/tmp/freenet-5124/secrets/transport_keypair"))
        );
        // Single-word keys, so this change cannot move them — but they are the
        // operator's key material, and nothing else in these tests asserts they
        // still bind.
        assert_eq!(
            cfg.secrets.nonce_path.as_deref(),
            Some(Path::new("/tmp/freenet-5124/secrets/nonce"))
        );
        assert_eq!(
            cfg.secrets.cipher_path.as_deref(),
            Some(Path::new("/tmp/freenet-5124/secrets/delegate_cipher"))
        );
    }

    /// The same, minus the three secret paths — for tests that go through
    /// `read_config`, which resolves those off disk and so cannot name files
    /// that do not exist.
    fn assert_seeded_values_bound_except_secrets(cfg: &Config) {
        assert_eq!(
            cfg.network_api.public_address,
            Some("203.0.113.7".parse::<IpAddr>().unwrap())
        );
        assert_eq!(cfg.network_api.public_port, Some(31339));
        assert_eq!(cfg.network_api.bandwidth_limit, Some(3_000_001));
        assert_eq!(cfg.network_api.total_bandwidth_limit, Some(2_000_002));
        assert_eq!(cfg.network_api.min_bandwidth_per_connection, Some(250_003));
        assert_eq!(
            cfg.network_api.blocked_addresses,
            Some(HashSet::from(["198.51.100.9:1234".parse().unwrap()]))
        );
        assert_eq!(cfg.network_api.event_loop_channel_capacity, 4096);
        assert!(cfg.network_api.skip_load_from_network);
        assert_eq!(cfg.log_level, tracing::log::LevelFilter::Debug);
        assert_eq!(
            cfg.config_paths.contracts_dir,
            PathBuf::from("/tmp/freenet-5124/contracts")
        );
        assert_eq!(
            cfg.config_paths.delegates_dir,
            PathBuf::from("/tmp/freenet-5124/delegates")
        );
        assert_eq!(
            cfg.config_paths.secrets_dir,
            PathBuf::from("/tmp/freenet-5124/secrets")
        );
        assert_eq!(
            cfg.config_paths.db_dir,
            PathBuf::from("/tmp/freenet-5124/db")
        );
        assert_eq!(
            cfg.config_paths.event_log,
            PathBuf::from("/tmp/freenet-5124/_EVENT_LOG")
        );
        assert_eq!(
            cfg.config_paths.data_dir,
            PathBuf::from("/tmp/freenet-5124")
        );
        assert_eq!(
            cfg.config_paths.config_dir,
            PathBuf::from("/tmp/freenet-5124/config")
        );
        assert_eq!(
            cfg.config_paths.log_dir,
            Some(PathBuf::from("/tmp/freenet-5124/logs"))
        );
        assert_eq!(
            cfg.config_paths.wasmtime_cache_dir,
            PathBuf::from("/tmp/freenet-5124/wasmtime-cache")
        );
        assert!(cfg.is_gateway);
        assert_eq!(cfg.max_blocking_threads, 17);
        // Keys that were always kebab-case, spot-checked so the documents are
        // exercised beyond the renamed set.
        assert_eq!(cfg.network_api.congestion_control, "bbr");
        assert_eq!(cfg.ws_api.per_user_op_burst, 101);
        assert_eq!(cfg.ws_api.hosted_max_active_users, 13);
        assert_eq!(cfg.shutdown_drain_secs, 42);
        assert_eq!(cfg.network_api.quic_max_paths.as_deref(), Some("7"));
        assert_eq!(cfg.network_api.quic_max_paths(), 7);
    }

    /// THE BUG (#5124): a `config.toml` key could not be spelled the way the
    /// rest of the file demonstrates. Following the hyphenated convention got
    /// you a silently-ignored setting (for keys with a default) or a refusal to
    /// start (for `log_level` / `is_gateway` / the `ConfigPaths` keys, which
    /// have none). Every key must now accept its kebab-case spelling.
    #[test]
    fn kebab_case_config_toml_keys_are_accepted() {
        let cfg: Config = toml::from_str(&kebab_config_toml())
            .expect("every config.toml key must be accepted in kebab-case");
        assert_seeded_values_bound(&cfg);
    }

    /// BACK-COMPAT: accepting the hyphenated spelling must not cost the
    /// underscored one. Every `config.toml` any release has ever written keeps
    /// working, unchanged and indefinitely.
    #[test]
    fn released_underscored_config_toml_keys_still_bind() {
        let cfg: Config = toml::from_str(RELEASED_CONFIG_TOML)
            .expect("a config.toml written by any release must still parse");
        assert_seeded_values_bound(&cfg);
    }

    /// An unset `transport-quic` is prefer on every platform; Windows
    /// joined first, once its crash-loop breaker was confirmed on a real Windows
    /// machine (#6031). The lib tests do not compile on Windows, so
    /// `tests/quic_breaker_windows.rs` pins the Windows half through the real
    /// binary. The default is not written into the config, so a default-off
    /// release turns QUIC off on every node that did not set the key.
    #[test]
    fn quic_is_prefer_by_default_on_linux_macos_and_windows() {
        use crate::transport::quic::QuicMode;
        let expected = if cfg!(any(
            target_os = "linux",
            target_os = "macos",
            target_os = "windows"
        )) {
            QuicMode::Prefer
        } else {
            QuicMode::Off
        };
        assert_eq!(QuicMode::default(), expected);
        assert_eq!(QuicMode::from_config_value(None), expected);
        let args = ConfigArgs::default();
        assert_eq!(
            args.network_api.transport_quic, None,
            "the default is not stored"
        );
        assert_eq!(
            QuicMode::from_config_value(args.network_api.transport_quic.as_deref()),
            expected
        );
    }

    /// `transport-quic` (#5940) is read from `config.toml` in kebab-case, is
    /// absent from a file that does not set it (so a release that predates
    /// it sees nothing new), and survives a rewrite of the file even when
    /// this binary does not know its value: a crash-loop rollback reinstalls
    /// an older binary, which must neither refuse to start nor drop a value
    /// a later release wrote. An unknown value turns QUIC off.
    #[test]
    fn transport_quic_round_trips_and_unknown_values_are_off() {
        let unset: Config = toml::from_str(RELEASED_CONFIG_TOML).unwrap();
        assert_eq!(unset.network_api.transport_quic, None);
        assert_eq!(
            unset.network_api.quic_settings().is_some(),
            crate::transport::quic::QuicMode::default_mode().builds_endpoint(),
            "an unset key builds an endpoint where the platform default does"
        );
        assert!(
            !toml::to_string(&unset).unwrap().contains("transport-quic"),
            "an unset key is not written"
        );

        for (value, on) in [
            ("shadow", true),
            ("prefer", true),
            ("off", false),
            ("a-later-mode", false),
        ] {
            let text = RELEASED_CONFIG_TOML.replacen(
                "mode = \"network\"\n",
                &format!("mode = \"network\"\ntransport-quic = \"{value}\"\n"),
                1,
            );
            assert_ne!(text, RELEASED_CONFIG_TOML, "the key was inserted");
            let cfg: Config = toml::from_str(&text)
                .unwrap_or_else(|e| panic!("transport-quic = {value:?} must parse: {e}"));
            assert_eq!(cfg.network_api.transport_quic.as_deref(), Some(value));
            assert_eq!(
                cfg.network_api.quic_settings().is_some(),
                on,
                "transport-quic = {value:?}"
            );
            let rewritten = toml::to_string(&cfg).unwrap();
            assert!(
                rewritten.contains(&format!("transport-quic = \"{value}\"")),
                "written back as it was read: {rewritten}"
            );
        }

        // `quic-max-paths`: kebab-case, and any value loads (so neither a
        // later release's value nor a typo stops the node from starting).
        // Integers and strings round-trip as written; other values are kept
        // as text or a placeholder. Only the parsed value is lowered or
        // ignored.
        assert!(
            toml::to_string(&unset)
                .unwrap()
                .contains("quic-max-paths = 7")
        );
        let without = RELEASED_CONFIG_TOML.replacen("quic-max-paths = 7\n", "", 1);
        assert_ne!(without, RELEASED_CONFIG_TOML, "the key was removed");
        let without: Config = toml::from_str(&without).unwrap();
        assert_eq!(without.network_api.quic_max_paths, None);
        assert!(
            !toml::to_string(&without)
                .unwrap()
                .contains("quic-max-paths"),
            "an unset key is not written"
        );
        for (written, kept, limit, rewritten) in [
            ("5", "5", 5, "quic-max-paths = 5"),
            ("1000000", "1000000", 200, "quic-max-paths = 1000000"),
            ("\"lots\"", "lots", 200, "quic-max-paths = \"lots\""),
            ("-3", "-3", 200, "quic-max-paths = -3"),
            ("2.5", "2.5", 200, "quic-max-paths = \"2.5\""),
            ("true", "true", 200, "quic-max-paths = \"true\""),
            (
                "[1, 2]",
                "<not a number>",
                200,
                "quic-max-paths = \"<not a number>\"",
            ),
        ] {
            let text = RELEASED_CONFIG_TOML.replacen(
                "quic-max-paths = 7\n",
                &format!("quic-max-paths = {written}\n"),
                1,
            );
            assert_ne!(text, RELEASED_CONFIG_TOML, "the key was replaced");
            let cfg: Config = toml::from_str(&text)
                .unwrap_or_else(|e| panic!("quic-max-paths = {written} must parse: {e}"));
            assert_eq!(cfg.network_api.max_connections, 200, "premise");
            assert_eq!(
                cfg.network_api.quic_max_paths.as_deref(),
                Some(kept),
                "{written}"
            );
            assert_eq!(cfg.network_api.quic_max_paths(), limit, "{written}");
            let out = toml::to_string(&cfg).unwrap();
            assert!(out.contains(rewritten), "{written}: {out}");
        }
    }

    /// The two spellings must be genuinely interchangeable, not merely both
    /// parseable. (Read with `assert_seeded_values_bound`, which is what stops
    /// this from passing on two identically-defaulted configs.)
    #[test]
    fn released_and_kebab_config_toml_are_equivalent() {
        let released: Config = toml::from_str(RELEASED_CONFIG_TOML).unwrap();
        let kebab: Config = toml::from_str(&kebab_config_toml()).unwrap();
        assert_eq!(
            toml::to_string(&released).unwrap(),
            toml::to_string(&kebab).unwrap(),
        );
    }

    /// `public-port` is accepted alongside `public-network-port`: the file's
    /// released key is `public_port`, so that is the spelling an operator
    /// hyphenating what they see will reach for, while the flag they read in
    /// `--help` is `--public-network-port`. Both work.
    #[test]
    fn both_kebab_spellings_of_public_port_are_accepted() {
        for key in ["public-network-port", "public-port"] {
            let doc = RELEASED_CONFIG_TOML.replace("\npublic_port = ", &format!("\n{key} = "));
            assert_ne!(
                doc, RELEASED_CONFIG_TOML,
                "the substitution did not fire, so `{key}` is not actually \
                 being exercised"
            );
            let cfg: Config =
                toml::from_str(&doc).unwrap_or_else(|e| panic!("`{key}` must be accepted: {e}"));
            assert_eq!(cfg.network_api.public_port, Some(31339), "{key}");
        }
    }

    /// STRUCTURAL GUARD (#5124): every key the node WRITES is also accepted
    /// hyphenated. Derived from the serialized output rather than from a
    /// hand-written fixture, so a field added later is covered without anyone
    /// remembering to extend a document — which is the exact discipline that
    /// failed and produced this bug.
    ///
    /// Limit worth knowing: this compares re-serialized bytes, so it can only
    /// see a lost binding whose value DIFFERS from what the field falls back
    /// to. A field seeded to its own default round-trips identically and slips
    /// past — see [`config_with_every_field_seeded`]'s seeding contract, and
    /// the set-equality check in
    /// `emitted_config_toml_keys_keep_their_released_spelling`, which catches
    /// that case for any always-emitted key regardless of its value.
    #[tokio::test]
    async fn every_emitted_config_key_is_also_accepted_in_kebab_case() {
        let temp_dir = tempfile::tempdir().unwrap();
        let base = clap_bare_args(temp_dir.path()).build().await.unwrap();
        let seeded = config_with_every_field_seeded(&base);

        let emitted = toml::to_string(&seeded).unwrap();
        let table: toml::Table = toml::from_str(&emitted).unwrap();
        let mut kebabbed = toml::Table::new();
        for (key, value) in &table {
            // Not `.collect()`: that would silently swallow a future pair of
            // keys that kebab to the same string, dropping one from the check.
            assert!(
                kebabbed
                    .insert(key.replace('_', "-"), value.clone())
                    .is_none(),
                "two emitted keys collide when hyphenated, at `{key}`"
            );
        }

        let renamed = table.keys().filter(|k| k.contains('_')).count();
        assert!(
            renamed >= CONFIG_KEY_SPELLINGS.len(),
            "expected at least {} underscored keys to rewrite, saw {renamed} — \
             if emitted keys became kebab-case, this guard and #5130's rollout \
             both need revisiting",
            CONFIG_KEY_SPELLINGS.len()
        );

        let reparsed: Config = toml::from_str(&toml::to_string(&kebabbed).unwrap())
            .expect("the kebab-case spelling of every emitted key must be accepted");
        assert_eq!(
            toml::to_string(&reparsed).unwrap(),
            emitted,
            "a key lost its value when spelled in kebab-case — it is missing a \
             #[serde(alias = \"...\")] for the hyphenated form"
        );
    }

    /// The exact set of `config.toml` keys #5127 shipped emitting with an
    /// underscore, written out INDEPENDENTLY of [`CONFIG_KEY_SPELLINGS`].
    ///
    /// Independent on purpose: a table cannot guard itself. Review demonstrated
    /// a green mutation that REORDERED a group so its kebab spelling came first
    /// and moved the `#[serde(rename)]` to match — self-consistent, no row
    /// deleted, and it is the edit a #5130 author following the table's own
    /// "first entry is what the node writes" instruction would naturally make.
    /// Pinning the count instead of the spellings could not see it.
    ///
    /// Removing an entry here means the node now writes that key under a
    /// spelling shipped releases cannot read. Do it only as part of #5130's
    /// rollout, having confirmed the release rollback would restore already
    /// accepts the new spelling.
    const KEYS_EMITTED_WITH_AN_UNDERSCORE: &[&str] = &[
        "public_network_address",
        "public_port",
        "bandwidth_limit",
        "total_bandwidth_limit",
        "min_bandwidth_per_connection",
        "blocked_addresses",
        "event_loop_channel_capacity",
        "skip_load_from_network",
        "transport_keypair",
        "log_level",
        "contracts_dir",
        "delegates_dir",
        "secrets_dir",
        "db_dir",
        "event_log",
        "data_dir",
        "config_dir",
        "log_dir",
        "wasmtime_cache_dir",
        "is_gateway",
        "max_blocking_threads",
    ];

    /// ROLLBACK SAFETY (#5124 / #5130): the node must keep WRITING the key
    /// spellings older releases can read.
    ///
    /// Crash-loop auto-rollback (#4073, `bin/commands/rollback.rs`) reinstalls
    /// the immediately-previous binary when a freshly-updated node crashes
    /// during probation. `config.toml` is rewritten on the first boot after an
    /// update, so if that rewrite used keys the previous release cannot parse,
    /// the rolled-back binary exits 1 on `missing field ...` — and rollback
    /// does not fire twice, so the node stays down until an operator edits the
    /// file by hand. That turns the brick-safety mechanism into the brick.
    ///
    /// So the emitted spelling may only change once EVERY release that
    /// rollback could restore already accepts the new one. This release makes
    /// the hyphenated spellings accepted; #5130 flips what is emitted, one
    /// release later. Until then this guard fails if the emitted format moves.
    #[tokio::test]
    async fn emitted_config_toml_keys_keep_their_released_spelling() {
        let temp_dir = tempfile::tempdir().unwrap();
        let base = clap_bare_args(temp_dir.path()).build().await.unwrap();
        // Everything in the table must actually be emitted for this guard to
        // see it; `transport_keypair` is the one key sourced from the real
        // build rather than the seed, so assert the premise instead of
        // skipping it — a filter would fail open if `build()` ever stopped
        // setting it.
        assert!(
            base.secrets.transport_keypair_path.is_some(),
            "the seeded config must carry a transport_keypair path, or this \
             guard silently stops covering that key"
        );
        let seeded = config_with_every_field_seeded(&base);
        let table: toml::Table = toml::from_str(&toml::to_string(&seeded).unwrap()).unwrap();

        let emitted_underscored: BTreeSet<&str> = table
            .keys()
            .filter(|key| key.contains('_'))
            .map(String::as_str)
            .collect();
        let tabled: BTreeSet<&str> = CONFIG_KEY_SPELLINGS
            .iter()
            .map(|group| group[0])
            .filter(|key| key.contains('_'))
            .collect();
        let pinned: BTreeSet<&str> = KEYS_EMITTED_WITH_AN_UNDERSCORE.iter().copied().collect();

        // Against the INDEPENDENT list first: this is the assertion that
        // survives the table being edited self-consistently.
        assert_eq!(
            emitted_underscored, pinned,
            "the keys WRITTEN with an underscore no longer match the set this \
             release shipped, which breaks crash-loop rollback (#4073) — read \
             KEYS_EMITTED_WITH_AN_UNDERSCORE's rustdoc and #5130 before \
             changing it"
        );

        // Set equality, not "every tabled key is emitted": the reverse
        // direction is what catches a NEW field landing with an underscored
        // key, and it catches it whatever value it was seeded with — unlike a
        // round-trip comparison, which cannot see a field whose lost binding
        // reproduces the same bytes.
        assert_eq!(
            emitted_underscored, tabled,
            "the set of keys WRITTEN with an underscore has changed. A key \
             here but not in CONFIG_KEY_SPELLINGS is a new field that should \
             have been named kebab-case from the start; a key there but not \
             here means the emitted spelling MOVED, which breaks crash-loop \
             rollback (#4073) — see this test's rustdoc and #5130."
        );
        assert_eq!(
            CONFIG_KEY_SPELLINGS.len(),
            KEYS_EMITTED_WITH_AN_UNDERSCORE.len(),
            "CONFIG_KEY_SPELLINGS gained or lost a group without the pinned \
             list moving with it"
        );
    }

    /// ROLLBACK SAFETY, the operator-edit direction: a config hand-written in
    /// kebab-case is normalized back to the emitted spelling on the first boot.
    ///
    /// That is what keeps an operator's edit from creating a file only new
    /// binaries can read — the same brick #4073 would otherwise hit, arrived at
    /// from the other side. It is a consequence of writing `Config` back out
    /// rather than an explicit mechanism, so it is easy to remove by accident;
    /// pinned so #5130 has to do it deliberately.
    #[tokio::test]
    async fn a_kebab_written_config_is_normalized_to_the_emitted_spelling() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path();
        let kebab = kebab_config_toml()
            .lines()
            .filter(|line| {
                !["transport-keypair = ", "nonce = ", "cipher = "]
                    .iter()
                    .any(|key| line.starts_with(key))
            })
            // Point the paths at the temp dir so the build does not touch the
            // developer's real data directories.
            .map(|line| line.replace("/tmp/freenet-5124", &dir.display().to_string()))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(local_config_toml(dir), kebab).unwrap();

        clap_bare_args(dir).build().await.unwrap();

        let rewritten: toml::Table =
            toml::from_str(&std::fs::read_to_string(local_config_toml(dir)).unwrap()).unwrap();
        for group in CONFIG_KEY_SPELLINGS {
            let emitted = group[0];
            // Every alias, not just the first: `public_port` has two, and the
            // second would otherwise never be checked here.
            for alias in &group[1..] {
                assert!(
                    !rewritten.contains_key(*alias) || *alias == emitted,
                    "`{alias}` survived the write-back; a released binary \
                     cannot read it, so a rollback onto one would not start"
                );
            }
        }
        assert!(
            rewritten.contains_key("log_level"),
            "the rewritten file must use the emitted spelling"
        );
    }

    /// [`RELEASED_CONFIG_TOML`] minus the three secret-path keys.
    ///
    /// `read_config` resolves those paths off disk, so a test that goes through
    /// it (rather than deserializing directly) must not name files that do not
    /// exist. Their aliases are covered by the direct-deserialization tests.
    fn released_config_toml_without_secret_paths() -> String {
        RELEASED_CONFIG_TOML
            .lines()
            .filter(|line| {
                !["transport_keypair = ", "nonce = ", "cipher = "]
                    .iter()
                    .any(|key| line.starts_with(key))
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Raw serde REFUSES a file that spells one key two ways — `duplicate
    /// field ...`. Pinned because it is the reason [`redundant_key_spellings`]
    /// exists: a config parse failure is fatal, so without that normalization
    /// accepting a second spelling would turn a file that booted on every
    /// earlier release (where the unrecognized spelling was ignored) into a
    /// node that will not start.
    #[test]
    fn raw_deserialization_rejects_a_key_spelled_two_ways() {
        let doc = format!("{RELEASED_CONFIG_TOML}bandwidth-limit = 999\n");
        let err = toml::from_str::<Config>(&doc).expect_err(
            "raw serde must reject the ambiguous file — read_config normalizes it first",
        );
        assert!(
            err.to_string().contains("duplicate"),
            "expected a duplicate-field error, got: {err}"
        );
    }

    /// REGRESSION for #5038: with both `config.toml` and a fuzzy-matching
    /// `config.bak.toml` present, `read_config` must load the exact name.
    ///
    /// Read the regression power of this test honestly: it depends on the
    /// order `read_dir` happens to yield, which is a property of the
    /// filesystem, NOT of the order the files were written. Measured on ext4
    /// (2000 trials per arm): insertion order makes no difference whatsoever,
    /// and with `config.bak.toml` as the only decoy the UNFIXED code picked
    /// `config.toml` anyway in 2000/2000 runs — i.e. this test on its own
    /// would have passed against the bug. Extra decoys are therefore present
    /// deliberately: ext4 orders entries by a per-filesystem hash seed, so the
    /// more `config*.toml` names compete, the smaller the chance that the
    /// exact one happens to come first. That lowers the odds of a vacuous
    /// pass; it does not eliminate them.
    ///
    /// The guarantee itself is pinned deterministically, and without any
    /// dependence on `read_dir` order, by
    /// `read_config_finds_exact_config_without_listing_the_directory` below.
    /// This test covers the ordinary case; that one covers the invariant.
    #[test]
    fn read_config_prefers_exact_config_toml_over_backup() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path();

        let exact_toml = released_config_toml_without_secret_paths();
        let decoy_toml = exact_toml.replace("log_level = \"debug\"", "log_level = \"trace\"");
        assert_ne!(
            exact_toml, decoy_toml,
            "the substitution did not fire, so both files would carry the same \
             log level and the assertion below could not distinguish them"
        );

        // `config.toml` is written FIRST on purpose. ext4 orders entries by a
        // hash seed, so write order is irrelevant there — but tmpfs is
        // insertion-ordered, and with the exact name written LAST the unfixed
        // code returned it 400/400 on /dev/shm, i.e. this test passed against
        // the bug. `tempfile::tempdir()` honours TMPDIR, so a runner with
        // TMPDIR on tmpfs would silently neuter it. Writing it first makes the
        // unfixed code pick a decoy on both filesystems.
        fs::write(dir.join("config.toml"), &exact_toml).unwrap();
        for decoy in [
            "config.bak.toml",
            "config.aaa.toml",
            "config.0.toml",
            "config.old.toml",
            "config.orig.toml",
        ] {
            fs::write(dir.join(decoy), &decoy_toml).unwrap();
        }

        let cfg = ConfigArgs::read_config(dir)
            .expect("read_config should succeed")
            .expect("a config file should be found");

        assert_eq!(
            cfg.log_level,
            tracing::log::LevelFilter::Debug,
            "read_config must load config.toml (log_level = debug), not a \
             config.*.toml backup (trace)"
        );
    }

    /// The #5038 guarantee, pinned so that it cannot pass by luck: when
    /// `config.toml` is present, `read_config` must not list the directory at
    /// all.
    ///
    /// The directory is made execute-only (`--x--x--x`), which on any POSIX
    /// filesystem permits resolving and opening a path THROUGH it while
    /// denying `readdir`. So the pre-fix implementation, whose very first act
    /// is `std::fs::read_dir(dir)?`, fails here with `PermissionDenied` no
    /// matter what order any filesystem would have returned — while the
    /// exact-match pass, which only ever calls `Path::is_file` on the two
    /// candidate names, is unaffected. Verified against the real code: the
    /// unfixed body returns `Err(PermissionDenied)`, the fixed body returns
    /// the config.
    ///
    /// Root bypasses POSIX permission checks, so under `euid == 0` the setup
    /// cannot produce the fault and the test would assert nothing. Rather
    /// than skip silently, it asserts that the denial actually happened, so a
    /// root CI runner fails loudly instead of going quietly vacuous.
    ///
    /// Unix-only: the mechanism is POSIX directory permissions, and this crate
    /// also builds for Windows.
    #[cfg(unix)]
    #[test]
    fn read_config_finds_exact_config_without_listing_the_directory() {
        use std::os::unix::fs::PermissionsExt;

        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_path_buf();
        fs::write(
            dir.join("config.toml"),
            released_config_toml_without_secret_paths(),
        )
        .unwrap();

        let original = fs::metadata(&dir).unwrap().permissions();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o111)).unwrap();

        // Everything between here and the restore must be panic-free, so the
        // temp dir is always left deletable; collect results, assert after.
        let listing = fs::read_dir(&dir).map(|_| ());
        let read = ConfigArgs::read_config(&dir);

        fs::set_permissions(&dir, original).unwrap();

        // Root bypasses POSIX permission checks, so under `euid == 0` the setup
        // cannot produce the fault and this test cannot assert anything.
        //
        // It SKIPS rather than failing, deliberately. `docker/test-runner`
        // (what `/freenet:linux-test` drives) runs `cargo test --workspace` as
        // root with no `--user`, so a hard assert breaks a supported local
        // workflow — and the obvious "fix" for a broken test is to delete the
        // assertion, which is the one real regression guard in this PR. The
        // skip is loud rather than silent, and GitHub CI runs `test_unit` as a
        // non-root runner user, so the guard is live where it actually gates.
        if listing.is_ok() {
            eprintln!(
                "SKIPPING read_config_finds_exact_config_without_listing_the_directory: \
                 readdir succeeded on a --x--x--x directory, so this is running as root \
                 (euid 0) and the fault this test depends on cannot be produced. This \
                 guard is exercised by the non-root GitHub CI run."
            );
            return;
        }
        assert_eq!(
            listing.map_err(|e| e.kind()),
            Err(std::io::ErrorKind::PermissionDenied),
            "readdir failed for a reason other than the permission fault this test \
             sets up, so it is not exercising the exact-match pass"
        );
        let cfg = read
            .expect("read_config must not list the directory when config.toml exists")
            .expect("config.toml is present");
        assert_eq!(cfg.log_level, tracing::log::LevelFilter::Debug);
    }

    /// REGRESSION for the shadowing branch: with BOTH `config.toml` and
    /// `config.json` present, `config.toml` wins — and that has to be pinned,
    /// because it is a behaviour this PR CREATED. The old fuzzy scan took
    /// whichever entry `read_dir` yielded first, so which format won was
    /// arbitrary; now it is settled, permanently, in toml's favour.
    ///
    /// That matters more than it looks: `build()` writes `config.toml`
    /// unconditionally, so a `config.json` operator gets one created beside
    /// theirs on first boot and from boot two their json is never read again.
    /// If that precedence is ever revisited, this test is where the decision
    /// is recorded.
    ///
    /// The json decoy is DERIVED from the same fixture as the toml rather than
    /// hand-written, so it is a genuinely loadable config. A hand-written
    /// `{"log_level": "error"}` is not — it is missing required fields, and the
    /// test would then pass because the json failed to parse rather than
    /// because toml was preferred. The `decoy` assertion below exists to keep
    /// that failure mode caught rather than assumed: it loads the json ALONE
    /// first and requires it to carry the distinguishing value.
    #[test]
    fn read_config_prefers_config_toml_over_a_valid_config_json() {
        let toml_src = released_config_toml_without_secret_paths();

        // Round-trip the fixture through `toml::Value` into JSON so the decoy
        // has exactly the fields a real config has, then flip the one value
        // this test distinguishes on.
        let mut value: toml::Value = toml::from_str(&toml_src).expect("fixture must parse as toml");
        if let Some(table) = value.as_table_mut() {
            table.insert(
                "log_level".to_string(),
                toml::Value::String("error".to_string()),
            );
        }
        let json_src = serde_json::to_string(&value).expect("fixture must serialise as json");

        // Prove the decoy is loadable ON ITS OWN, so the assertion below is
        // about precedence and not about the json being unreadable.
        let json_only = tempfile::tempdir().unwrap();
        fs::write(json_only.path().join("config.json"), &json_src).unwrap();
        let decoy = ConfigArgs::read_config(json_only.path())
            .expect("the json decoy must itself be readable")
            .expect("config.json is present");
        assert_eq!(
            decoy.log_level,
            tracing::log::LevelFilter::Error,
            "the decoy does not carry the log level this test distinguishes on"
        );

        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path();
        fs::write(dir.join("config.toml"), &toml_src).unwrap();
        fs::write(dir.join("config.json"), &json_src).unwrap();

        let cfg = ConfigArgs::read_config(dir)
            .expect("read_config should succeed")
            .expect("a config file should be found");
        assert_eq!(
            cfg.log_level,
            tracing::log::LevelFilter::Debug,
            "config.toml must win when both exact names are present; got the \
             config.json value instead"
        );
    }

    /// With no exact `config.toml` / `config.json`, the fuzzy fallback must
    /// still find a `config*` file — the exact-match pass must not have
    /// narrowed what `read_config` accepts.
    #[test]
    fn read_config_fuzzy_fallback_when_no_exact_match() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path();

        let backup_toml = released_config_toml_without_secret_paths()
            .replace("log_level = \"debug\"", "log_level = \"warn\"");
        fs::write(dir.join("config.bak.toml"), &backup_toml).unwrap();

        let cfg = ConfigArgs::read_config(dir)
            .expect("read_config should succeed")
            .expect("a config file should be found");

        assert_eq!(
            cfg.log_level,
            tracing::log::LevelFilter::Warn,
            "fuzzy fallback should pick up config.bak.toml when no exact match exists"
        );
    }

    /// REGRESSION (found in review of this PR): a config that spells one key
    /// both ways must still boot, and must keep the value it had before the
    /// upgrade.
    ///
    /// The operator most likely to have such a file is exactly the one who hit
    /// #5124 — tried `bandwidth-limit`, saw nothing happen, added
    /// `bandwidth_limit`, left the dead line. That file works on every shipped
    /// release. Accepting both spellings without this normalization turns it
    /// into `Error: TOML parse error at line 1, column 1 / duplicate field`,
    /// exit 1 — which `bin/commands/rollback.rs` counts as a crash.
    #[test]
    fn a_key_spelled_two_ways_keeps_the_value_the_previous_release_used() {
        let temp_dir = tempfile::tempdir().unwrap();
        // The hyphenated line is the operator's failed attempt; the underscored
        // one is what the node wrote and what the previous release honored.
        let doc = format!(
            "{}\nbandwidth-limit = 999\n",
            released_config_toml_without_secret_paths()
        );
        std::fs::write(temp_dir.path().join("config.toml"), doc).unwrap();

        let cfg = ConfigArgs::read_config(temp_dir.path())
            .expect("a config spelling one key two ways must still load")
            .expect("config.toml is present");
        assert_eq!(
            cfg.network_api.bandwidth_limit,
            Some(3_000_001),
            "the spelling the node emits must win, so an upgrade never silently \
             changes a node's effective configuration"
        );
        // Every other key must survive the normalized parse too: resolving the
        // ambiguity routes the whole document through a different deserializer
        // (`toml::Value::try_into` rather than `from_str`), so assert the lot
        // rather than the one key the test is named for.
        assert_seeded_values_bound_except_secrets(&cfg);
    }

    /// Same normalization, but between two ALIASES of one key, where neither is
    /// the emitted spelling. Declaration order in [`CONFIG_KEY_SPELLINGS`]
    /// decides, so the outcome is deterministic rather than dependent on the
    /// order the keys happen to appear in the file.
    #[test]
    fn two_aliases_of_one_key_resolve_deterministically() {
        let temp_dir = tempfile::tempdir().unwrap();
        let base = released_config_toml_without_secret_paths();
        // Assert on the SUBSTITUTION, before appending: `doc != base` would
        // hold either way because of the appended line, so that check could
        // never fail. (Which is the defect it was added to prevent — caught in
        // review of the commit that added it.)
        let substituted = base.replace("\npublic_port = ", "\npublic-network-port = ");
        let doc = substituted.clone() + "\npublic-port = 31999\n";
        assert!(
            substituted != base,
            "the substitution did not fire, so this would silently collapse \
             into a duplicate of the emitted-vs-alias test and stop covering \
             alias-vs-alias precedence"
        );
        std::fs::write(temp_dir.path().join("config.toml"), doc).unwrap();

        let cfg = ConfigArgs::read_config(temp_dir.path())
            .expect("two aliases of one key must not stop the node booting")
            .expect("config.toml is present");
        assert_eq!(cfg.network_api.public_port, Some(31339));
    }

    /// The normalization must not fire on a well-formed file: a file spelling
    /// each key once takes the plain string-parse path, whose errors carry the
    /// line/column spans a value-level parse would lose.
    #[test]
    fn a_well_formed_config_has_no_redundant_spellings() {
        for doc in [RELEASED_CONFIG_TOML.to_string(), kebab_config_toml()] {
            let table: toml::Table = toml::from_str(&doc).unwrap();
            assert!(
                redundant_key_spellings(
                    CONFIG_KEY_SPELLINGS,
                    "config.toml",
                    |key| table.contains_key(key),
                    |key| table.get(key).map(|v| v.to_string()).unwrap_or_default()
                )
                .is_empty(),
                "no key is spelled twice here, so nothing may be dropped"
            );
        }
    }

    /// The UDP-only transport keys (D-1) must keep parsing in a config file
    /// after the legacy UDP transport is removed, where they are accepted and
    /// ignored. Parse each one, in every spelling, and check it is reported as
    /// in use. When a key is removed from `NetworkApiConfig` instead of
    /// ignored, this fails to parse and the rollback case it guards breaks.
    #[test]
    fn udp_only_transport_keys_still_parse_and_are_reported() {
        let cases: &[(&str, &str, &str)] = &[
            (
                "min_bandwidth_per_connection",
                "2000000",
                "min-bandwidth-per-connection",
            ),
            (
                "min-bandwidth-per-connection",
                "2000000",
                "min-bandwidth-per-connection",
            ),
            ("streaming-threshold", "131072", "streaming-threshold"),
            ("ledbat-min-ssthresh", "204800", "ledbat-min-ssthresh"),
            ("congestion-control", "\"bbr\"", "congestion-control"),
            ("bbr-startup-rate", "5000000", "bbr-startup-rate"),
        ];
        for (key, value, reported) in cases {
            let cfg: NetworkApiConfig = toml::from_str(&format!("{key} = {value}\n"))
                .unwrap_or_else(|e| panic!("`{key}` no longer parses in config.toml: {e}"));
            assert_eq!(
                cfg.udp_only_settings_in_use(),
                vec![*reported],
                "`{key}` set to {value} must be reported, and nothing else"
            );
        }
    }

    #[test]
    fn udp_only_settings_report_nothing_at_their_defaults() {
        let cfg: NetworkApiConfig = toml::from_str("").unwrap();
        assert!(cfg.udp_only_settings_in_use().is_empty());
        let cfg: NetworkApiConfig = toml::from_str("congestion-control = \"FixedRate\"").unwrap();
        assert!(cfg.udp_only_settings_in_use().is_empty());
    }

    /// [`CONFIG_KEY_SPELLINGS`] drives the duplicate-spelling normalization,
    /// and the `#[serde(alias = ...)]` attributes drive what deserializes.
    /// They are two hand-maintained lists of the same fact, so pin that every
    /// spelling in the table is genuinely accepted — a stale entry would
    /// silently drop a key the file legitimately uses.
    #[test]
    fn key_spelling_groups_match_the_serde_aliases() {
        let baseline =
            toml::to_string(&toml::from_str::<Config>(RELEASED_CONFIG_TOML).unwrap()).unwrap();
        for group in CONFIG_KEY_SPELLINGS {
            let emitted = group[0];
            for spelling in *group {
                let doc = RELEASED_CONFIG_TOML
                    .replace(&format!("\n{emitted} = "), &format!("\n{spelling} = "));
                assert!(
                    doc != RELEASED_CONFIG_TOML || *spelling == emitted,
                    "RELEASED_CONFIG_TOML does not carry `{emitted}`, so this \
                     group is untested"
                );
                let parsed = toml::from_str::<Config>(&doc).unwrap_or_else(|e| {
                    panic!("`{spelling}` is in CONFIG_KEY_SPELLINGS but is not accepted: {e}")
                });
                // `is_ok()` alone would prove nothing: `Config` flattens and
                // sets no `deny_unknown_fields`, so an unknown key parses
                // happily and is discarded. Compare against the baseline
                // instead — that is what proves the spelling bound to THIS
                // field with the same value, rather than being ignored.
                assert_eq!(
                    toml::to_string(&parsed).unwrap(),
                    baseline,
                    "`{spelling}` parsed but did not bind to the same field \
                     and value as `{emitted}` — it is being ignored as an \
                     unknown key"
                );
            }
        }
    }

    /// The `config.json` branch of `read_config` got the same two-path rewrite
    /// as the TOML one and had no coverage at all — every other test here is
    /// TOML. Covers both halves: the hyphenated spelling is accepted, and an
    /// ambiguous file resolves to the spelling the node emits.
    #[tokio::test]
    async fn config_json_accepts_both_spellings_and_resolves_duplicates() {
        let as_json = || {
            let table = toml::from_str::<toml::Table>(&released_config_toml_without_secret_paths())
                .unwrap();
            serde_json::to_value(table).unwrap()
        };

        // (a) hyphenated only — the key must bind.
        let temp_dir = tempfile::tempdir().unwrap();
        let mut doc = as_json();
        let object = doc.as_object_mut().unwrap();
        let value = object.remove("bandwidth_limit").unwrap();
        object.insert("bandwidth-limit".to_string(), value);
        std::fs::write(
            temp_dir.path().join("config.json"),
            serde_json::to_string_pretty(&doc).unwrap(),
        )
        .unwrap();
        let cfg = ConfigArgs::read_config(temp_dir.path())
            .expect("a config.json using the hyphenated key must load")
            .expect("config.json is present");
        assert_eq!(cfg.network_api.bandwidth_limit, Some(3_000_001));

        // (b) both spellings — the emitted one wins, and the file still loads.
        let temp_dir = tempfile::tempdir().unwrap();
        let mut doc = as_json();
        doc.as_object_mut()
            .unwrap()
            .insert("bandwidth-limit".to_string(), 999.into());
        std::fs::write(
            temp_dir.path().join("config.json"),
            serde_json::to_string_pretty(&doc).unwrap(),
        )
        .unwrap();
        let cfg = ConfigArgs::read_config(temp_dir.path())
            .expect("a config.json naming one key twice must still load")
            .expect("config.json is present");
        assert_eq!(
            cfg.network_api.bandwidth_limit,
            Some(3_000_001),
            "the spelling the node emits must win, as it does for TOML"
        );
    }

    /// REGRESSION (introduced and caught within this PR): a JSON `null` under
    /// one spelling, beside a real value under the other.
    ///
    /// Treating the `null` as merely absent left it in the document, so serde
    /// still saw the field twice and `read_config` failed with `duplicate
    /// field` — the node would not start, on a file that booted before. The
    /// null has to be REMOVED for the surviving spelling to bind.
    #[tokio::test]
    async fn config_json_null_does_not_shadow_or_break_the_other_spelling() {
        for (name, null_key, value_key) in [
            (
                "null under the emitted spelling",
                "bandwidth_limit",
                "bandwidth-limit",
            ),
            ("null under the alias", "bandwidth-limit", "bandwidth_limit"),
        ] {
            let temp_dir = tempfile::tempdir().unwrap();
            let table = toml::from_str::<toml::Table>(&released_config_toml_without_secret_paths())
                .unwrap();
            let mut doc = serde_json::to_value(table).unwrap();
            let object = doc.as_object_mut().unwrap();
            object.insert(null_key.to_string(), serde_json::Value::Null);
            object.insert(value_key.to_string(), 999.into());
            std::fs::write(
                temp_dir.path().join("config.json"),
                serde_json::to_string(&doc).unwrap(),
            )
            .unwrap();

            let cfg = ConfigArgs::read_config(temp_dir.path())
                .unwrap_or_else(|e| panic!("{name}: the node must still start: {e}"))
                .unwrap_or_else(|| panic!("{name}: config.json is present"));
            assert_eq!(
                cfg.network_api.bandwidth_limit,
                Some(999),
                "{name}: the real value must win over a null"
            );
        }
    }

    /// A lone `null` still means unset, as it always did.
    #[tokio::test]
    async fn config_json_lone_null_leaves_the_setting_unset() {
        let temp_dir = tempfile::tempdir().unwrap();
        let table =
            toml::from_str::<toml::Table>(&released_config_toml_without_secret_paths()).unwrap();
        let mut doc = serde_json::to_value(table).unwrap();
        doc.as_object_mut()
            .unwrap()
            .insert("bandwidth_limit".to_string(), serde_json::Value::Null);
        std::fs::write(
            temp_dir.path().join("config.json"),
            serde_json::to_string(&doc).unwrap(),
        )
        .unwrap();
        let cfg = ConfigArgs::read_config(temp_dir.path())
            .expect("a lone null must not be an error")
            .expect("config.json is present");
        assert_eq!(cfg.network_api.bandwidth_limit, None);
    }

    /// The null handling is scoped to groups that are actually ambiguous, so a
    /// lone null keeps exactly the meaning it had before this change — and a
    /// document with no duplicate spelling keeps the direct parse, and with it
    /// its line/column spans.
    ///
    /// Sweeping every null unconditionally, as the first version did, silently
    /// widened two things: a null on a defaulted key started falling back to
    /// the default instead of erroring, and any document containing one lost
    /// its spans.
    #[tokio::test]
    async fn a_lone_json_null_neither_widens_nor_costs_the_spans() {
        let write =
            |dir: &Path, mutate: &dyn Fn(&mut serde_json::Map<String, serde_json::Value>)| {
                let table =
                    toml::from_str::<toml::Table>(&released_config_toml_without_secret_paths())
                        .unwrap();
                let mut doc = serde_json::to_value(table).unwrap();
                mutate(doc.as_object_mut().unwrap());
                std::fs::write(
                    dir.join("config.json"),
                    serde_json::to_string(&doc).unwrap(),
                )
                .unwrap();
            };

        // A lone null on a key whose type rejects it is still an error.
        let temp_dir = tempfile::tempdir().unwrap();
        write(temp_dir.path(), &|object| {
            object.insert("max_blocking_threads".to_string(), serde_json::Value::Null);
        });
        ConfigArgs::read_config(temp_dir.path())
            .expect_err("a lone null on a non-Option key must stay an error");

        // And an unrelated type error in a document containing a lone null
        // still reports where it is.
        let temp_dir = tempfile::tempdir().unwrap();
        write(temp_dir.path(), &|object| {
            object.insert("bandwidth_limit".to_string(), serde_json::Value::Null);
            object.insert("ws-api-port".to_string(), "not a port".into());
        });
        let err = ConfigArgs::read_config(temp_dir.path())
            .expect_err("a type error must still be an error")
            .to_string();
        assert!(
            err.contains("line") && err.contains("column"),
            "a document with no duplicate spelling must keep the \
             span-preserving parse; got: {err}"
        );
    }

    /// REGRESSION (found in review): the same duplicate-spelling case as
    /// `config.toml`, but nested inside `[[gateways]]` — and nastier, because
    /// the failure is INTERMITTENT. The local-cache read on the
    /// remote-index-success path swallows parse errors while the fallback path
    /// propagates them, so a node with such a file runs for months and then
    /// refuses to start the first time freenet.org is unreachable.
    #[test]
    fn gateways_toml_public_key_spelled_two_ways_still_loads() {
        let doc = "[[gateways]]\n\
                   public_key = \"/tmp/freenet-5124/vega.pub\"\n\
                   public-key = \"/tmp/freenet-5124/stale.pub\"\n\
                   location = 0.25\n\
                   \n\
                   [gateways.address]\n\
                   host = \"gw1.freenet.org\"\n\
                   port = 31337\n";
        assert!(
            toml::from_str::<Gateways>(doc).is_err(),
            "precondition: raw serde rejects the ambiguous file"
        );
        let gateways = parse_gateways_toml(doc, "gateways.toml")
            .expect("a gateways.toml naming one key twice must still load");
        assert_eq!(
            gateways.gateways[0].public_key_path,
            PathBuf::from("/tmp/freenet-5124/vega.pub"),
            "the spelling the node writes must win, as it does for config.toml"
        );
        // The rest of the entry must survive the normalized parse too — it goes
        // through a different deserializer than the direct path.
        assert_eq!(gateways.gateways[0].location, Some(0.25));
    }

    /// The warning must name the source it was given, not a hardcoded file.
    /// `parse_gateways_toml` also parses the REMOTE index, where a duplicate
    /// spelling would otherwise send every operator on the network to edit an
    /// innocent local file — so the label being a parameter is the point, and
    /// nothing else pins it.
    #[test]
    fn the_gateways_warning_names_the_source_it_was_given() {
        let table: toml::Table =
            toml::from_str("public_key = \"/tmp/a.pub\"\npublic-key = \"/tmp/b.pub\"\n").unwrap();
        for source in ["gateways.toml", "https://freenet.org/keys/gateways.toml"] {
            let reported = redundant_key_spellings(
                GATEWAY_KEY_SPELLINGS,
                source,
                |key| table.contains_key(key),
                |key| table.get(key).map(|v| v.to_string()).unwrap_or_default(),
            );
            let [(_, message)] = reported.as_slice() else {
                panic!("expected one redundant spelling, got {reported:?}");
            };
            assert!(
                message.contains(source),
                "the warning must name `{source}`; got: {message}"
            );
        }
    }

    /// Both emissions must survive.
    ///
    /// The `eprintln!` is the load-bearing one: `read_config` runs inside
    /// `ConfigArgs::build`, one line before `set_logger`, so no subscriber
    /// exists yet and the tracing event alone goes nowhere. Deleting it returns
    /// the operator to silence about a setting the node just ignored — which is
    /// the #5124 failure itself, arriving through the fix for it. Deleting
    /// either was otherwise green.
    ///
    /// Source-scraped, and honest about being so: capturing stderr in-process
    /// is awkward, and a scrape that says why beats no guard at all.
    #[test]
    fn the_duplicate_spelling_warning_is_still_emitted_both_ways() {
        let source = include_str!("config.rs");
        let body = source
            .split("fn redundant_key_spellings(")
            .nth(1)
            .expect("redundant_key_spellings must exist")
            .split("\nfn ")
            .next()
            .expect("its body must be delimited by the next item");
        // Needles assembled at runtime and matched on the CALL, not the macro
        // name: written literally they would match this test's own text, and
        // the bare macro name also matches the prose comment beside the
        // emissions. Both traps were hit writing this.
        for emission in [
            format!("tracing::warn!(\"{{{}}}\")", "message"),
            format!("eprintln!(\"warning: {{{}}}\")", "message"),
        ] {
            assert!(
                body.contains(&emission),
                "`redundant_key_spellings` must still emit `{emission}` — see \
                 this test's rustdoc for why both are needed"
            );
        }
    }

    /// ...and the remote-index call site must actually PASS its URL (through
    /// `parse_index_tolerating_bad_entries`, which hands it on to
    /// `parse_gateways_toml`).
    ///
    /// The message-formatting test above pins what `redundant_key_spellings`
    /// produces; this pins the one line that decides which source it is told
    /// about. Reverting that argument to a hardcoded `"gateways.toml"` is
    /// otherwise invisible — it was, and that is the whole of what the commit
    /// threading `source` through changed. Source-scraped because exercising it
    /// for real would mean serving a duplicate-spelling index over HTTP and
    /// capturing stderr.
    #[test]
    fn the_remote_gateway_index_is_parsed_under_its_own_url() {
        let source = include_str!("config.rs");
        // Assembled at runtime: spelled out as a literal, the needle would
        // appear in this test's own text and match itself. (It did.)
        let needle = format!("parse_index_tolerating_bad_entries(&response, {})", "url");
        assert!(
            source.contains(&needle),
            "load_gateways_from_index must pass the index URL as the source \
             label, or a duplicate spelling published upstream tells every \
             operator on the network to edit their own innocent gateways.toml"
        );
    }

    /// The gateways two-path parse has the same justification as the config
    /// one, and the same risk of being read as dead weight later.
    #[test]
    fn an_unambiguous_broken_gateways_toml_keeps_its_line_and_column() {
        let doc = "[[gateways]]\npublic_key = 42\n\n[gateways.address]\nhost = \"a\"\n";
        let err = parse_gateways_toml(doc, "gateways.toml")
            .expect_err("a type error must still be an error")
            .to_string();
        assert!(
            err.contains("line") && err.contains("column"),
            "an unambiguous file must take the span-preserving parse; got: {err}"
        );
    }

    /// The `native` mark defaults to off, is written only when set, and
    /// survives the cache round trip.
    #[test]
    fn gateways_toml_native_mark_defaults_off_and_round_trips() {
        // The published index today: no mark, so no gateway is native.
        let today = "[[gateways]]\npublic_key = \"keys/public.nova.gw.pem\"\n\
                     \n[gateways.address]\nhostname = \"nova.locut.us:31337\"\n";
        let gateways = parse_gateways_toml(today, "gateways.toml").unwrap();
        assert!(!gateways.gateways[0].native);
        // An unmarked gateway is written as before: no `native` key, so a
        // cache this release writes is the cache the last one wrote.
        let written = toml::to_string(&gateways).unwrap();
        assert!(!written.contains("native"), "{written}");

        let marked = "[[gateways]]\npublic_key = \"keys/public.nova.gw.pem\"\nnative = true\n\
                      \n[gateways.address]\nhostname = \"nova.locut.us:31337\"\n";
        let gateways = parse_gateways_toml(marked, "gateways.toml").unwrap();
        assert!(gateways.gateways[0].native);
        let reread =
            parse_gateways_toml(&toml::to_string(&gateways).unwrap(), "gateways.toml").unwrap();
        assert!(reread.gateways[0].native, "the cache keeps the mark");

        // A release before this field reads a marked index as it reads any
        // key it does not know: ignored. Shown here with a key this release
        // does not know.
        let later = "[[gateways]]\npublic_key = \"keys/public.nova.gw.pem\"\nnot_yet_a_key = 3\n\
                     \n[gateways.address]\nhostname = \"nova.locut.us:31337\"\n";
        let gateways = parse_gateways_toml(later, "gateways.toml").unwrap();
        assert_eq!(gateways.gateways.len(), 1);
    }

    /// `host_address` is `gateways.toml`'s OTHER key with this history — the
    /// legacy single-string address form, and what the node emits for
    /// `Address::HostAddress`. Hyphenating the key their own file contains gave
    /// operators `gateway address must specify one of ...` naming the key they
    /// had just specified.
    #[test]
    fn gateways_toml_host_address_is_accepted_in_both_spellings() {
        for key in ["host_address", "host-address"] {
            let doc = format!(
                "[[gateways]]\npublic_key = \"/tmp/freenet-5124/vega.pub\"\n\
                 \n[gateways.address]\n{key} = \"203.0.113.1:31337\"\n"
            );
            let gateways = parse_gateways_toml(&doc, "gateways.toml")
                .unwrap_or_else(|e| panic!("`{key}` must be accepted: {e}"));
            assert_eq!(
                gateways.gateways[0].address,
                Address::HostAddress("203.0.113.1:31337".parse().unwrap()),
                "{key}"
            );
        }
    }

    /// ... and naming it both ways must not stop the node booting, the same as
    /// one level up.
    #[test]
    fn gateways_toml_host_address_spelled_two_ways_still_loads() {
        let doc = "[[gateways]]\n\
                   public_key = \"/tmp/freenet-5124/vega.pub\"\n\
                   \n\
                   [gateways.address]\n\
                   host_address = \"203.0.113.1:31337\"\n\
                   host-address = \"198.51.100.9:1234\"\n";
        assert!(
            toml::from_str::<Gateways>(doc).is_err(),
            "precondition: raw serde rejects the ambiguous nested table"
        );
        let gateways = parse_gateways_toml(doc, "gateways.toml")
            .expect("a nested address naming one key twice must still load");
        assert_eq!(
            gateways.gateways[0].address,
            Address::HostAddress("203.0.113.1:31337".parse().unwrap()),
            "the spelling the node writes must win"
        );
    }

    /// The two-path parse exists so an ordinary broken file keeps its
    /// line/column span, which a value-level parse loses. Pinned, because once
    /// #5130 makes normalization common someone will read the direct branch as
    /// dead weight.
    #[test]
    fn an_unambiguous_broken_config_keeps_its_line_and_column() {
        let temp_dir = tempfile::tempdir().unwrap();
        let doc = released_config_toml_without_secret_paths().replace(
            "max_blocking_threads = 17",
            "max_blocking_threads = \"not a number\"",
        );
        std::fs::write(temp_dir.path().join("config.toml"), doc).unwrap();
        let err = ConfigArgs::read_config(temp_dir.path())
            .expect_err("a type error must still be an error")
            .to_string();
        assert!(
            err.contains("line") && err.contains("column"),
            "an unambiguous file must take the span-preserving parse; got: {err}"
        );
    }

    /// A broken file written by a release before `PRESENCE_CONFIG_FORMAT`
    /// holds keys that read as unset (its `telemetry-enabled = true` among
    /// them), so it is not read by the plain text parse that keeps error
    /// positions. When nothing parses, `build()` must still report where the
    /// error is: the line and column of the bad value.
    #[tokio::test]
    async fn a_broken_released_config_reports_the_line_and_column_from_build() {
        let temp_dir = tempfile::tempdir().unwrap();
        let doc = released_config_toml_without_secret_paths().replace(
            "max_blocking_threads = 17",
            "max_blocking_threads = \"not a number\"",
        );
        assert!(
            doc.lines().any(|l| l == "telemetry-enabled = true"),
            "the fixture must hold a key that reads as unset, or this does not \
             reach the fallback parse"
        );
        let line = doc
            .lines()
            .position(|l| l.starts_with("max_blocking_threads = "))
            .unwrap()
            + 1;
        let column = "max_blocking_threads = ".len() + 1;
        std::fs::write(temp_dir.path().join("config.toml"), &doc).unwrap();
        let err = clap_bare_args(temp_dir.path())
            .build()
            .await
            .expect_err("a type error must fail the build");
        let err = format!("{err:#}");
        assert!(
            err.contains(&format!("line {line}, column {column}")),
            "the error must point at line {line}, column {column}; got: {err}"
        );
        assert!(err.contains("max_blocking_threads"), "{err}");
    }

    /// The same broken file, also spelling a key two ways. Parsing the text
    /// would report the duplicate spelling, which the reader resolves on its
    /// own (`redundant_key_spellings`), instead of the real error, so the
    /// reader reports the table-level error and its field.
    #[tokio::test]
    async fn a_broken_config_with_a_duplicate_spelling_reports_the_real_error() {
        let temp_dir = tempfile::tempdir().unwrap();
        // The bad value is in the same flattened section as the duplicate:
        // serde buffers that section, so a text parse meets the duplicate
        // before the bad value.
        let doc = released_config_toml_without_secret_paths()
            .replace(
                "total_bandwidth_limit = 2000002",
                "total_bandwidth_limit = \"not a number\"",
            )
            .replace(
                "bandwidth_limit = 3000001",
                "bandwidth_limit = 3000001\nbandwidth-limit = 5000000",
            );
        assert!(doc.contains("total_bandwidth_limit = \"not a number\""));
        std::fs::write(temp_dir.path().join("config.toml"), &doc).unwrap();
        let err = clap_bare_args(temp_dir.path())
            .build()
            .await
            .expect_err("a type error must fail the build");
        let err = format!("{err:#}");
        assert!(
            err.contains("not a number") && !err.contains("duplicate"),
            "the error must name the bad value, not the duplicate spelling; got: {err}"
        );
    }

    /// The warning is the whole compensation for the precedence rule ignoring
    /// the operator's newer line, so pin what it says: both keys, both values,
    /// which one is in effect, and which line to delete.
    #[test]
    fn the_duplicate_spelling_warning_names_both_values_and_the_remedy() {
        let table: toml::Table =
            toml::from_str("bandwidth_limit = 10000000\nbandwidth-limit = 50000000\n").unwrap();
        let reported = redundant_key_spellings(
            CONFIG_KEY_SPELLINGS,
            "config.toml",
            |key| table.contains_key(key),
            |key| table.get(key).map(|v| v.to_string()).unwrap_or_default(),
        );
        let [(ignored, message)] = reported.as_slice() else {
            panic!("expected exactly one redundant spelling, got {reported:?}");
        };
        assert_eq!(*ignored, "bandwidth-limit");
        for expected in [
            "bandwidth-limit",                   // the key being ignored
            "= 50000000",                        // ... its value, bare not re-quoted
            "bandwidth_limit",                   // the key that wins
            "= 10000000",                        // ... and the value now in effect
            "delete the `bandwidth_limit` line", // the remedy
            "config.toml",                       // where to do it
        ] {
            assert!(
                message.contains(expected),
                "the warning must mention `{expected}`; got: {message}"
            );
        }

        // A string value keeps exactly ONE level of quoting. Escaping the TOML
        // rendering a second time turned every path into `"\"/srv\""` and every
        // integer into a quoted string — making the message worse than it was
        // before it was made safe.
        let table: toml::Table =
            toml::from_str("data_dir = \"/var/lib/freenet\"\ndata-dir = \"/srv/freenet\"\n")
                .unwrap();
        let reported = redundant_key_spellings(
            CONFIG_KEY_SPELLINGS,
            "config.toml",
            |key| table.contains_key(key),
            |key| table.get(key).map(|v| v.to_string()).unwrap_or_default(),
        );
        let [(_, message)] = reported.as_slice() else {
            panic!("expected one redundant spelling");
        };
        assert!(
            message.contains("= \"/srv/freenet\""),
            "a string value must be quoted once, not escaped twice; got: {message}"
        );

        // ...but a value that could forge a log line is escaped onto one line.
        let table: toml::Table = toml::from_str(
            "data_dir = \"/var/lib/freenet\"\ndata-dir = \"\"\"\nwarning: forged\n/srv\"\"\"\n",
        )
        .unwrap();
        let reported = redundant_key_spellings(
            CONFIG_KEY_SPELLINGS,
            "config.toml",
            |key| table.contains_key(key),
            |key| table.get(key).map(|v| v.to_string()).unwrap_or_default(),
        );
        let [(_, message)] = reported.as_slice() else {
            panic!("expected one redundant spelling");
        };
        assert!(
            !message.contains('\n'),
            "a newline-bearing value must not break the message onto a second \
             line, or a remote index could forge log entries; got: {message}"
        );

        // The same for the Unicode line separators. They cannot forge a line in
        // journald or stderr, which split on `\n` — this is for a downstream
        // consumer that treats them as breaks, and it is here so the belt-and-
        // braces cannot be dropped silently.
        let table: toml::Table =
            toml::from_str("data_dir = \"/var/lib/freenet\"\ndata-dir = \"a\\u2028b\\u2029c\"\n")
                .unwrap();
        let reported = redundant_key_spellings(
            CONFIG_KEY_SPELLINGS,
            "config.toml",
            |key| table.contains_key(key),
            |key| table.get(key).map(|v| v.to_string()).unwrap_or_default(),
        );
        let [(_, message)] = reported.as_slice() else {
            panic!("expected one redundant spelling");
        };
        assert!(
            !message.contains(['\u{2028}', '\u{2029}']),
            "Unicode line separators must be escaped out of the message; got: \
             {message}"
        );

        // ...and a very long one is capped. The third leg of the same
        // hardening: without it a hostile index can flood the journal with a
        // single enormous value rather than with extra lines.
        let long = "x".repeat(400);
        let table: toml::Table =
            toml::from_str(&format!("data_dir = \"/var\"\ndata-dir = \"{long}\"\n")).unwrap();
        let reported = redundant_key_spellings(
            CONFIG_KEY_SPELLINGS,
            "config.toml",
            |key| table.contains_key(key),
            |key| table.get(key).map(|v| v.to_string()).unwrap_or_default(),
        );
        let [(_, message)] = reported.as_slice() else {
            panic!("expected one redundant spelling");
        };
        assert!(
            message.contains("(truncated)") && !message.contains(&long),
            "a very long value must be capped; got {} chars",
            message.len()
        );
    }

    /// Every `#[serde(alias = "...")]` in the config types must appear in
    /// [`CONFIG_KEY_SPELLINGS`] or [`GATEWAY_KEY_SPELLINGS`].
    ///
    /// `key_spelling_groups_match_the_serde_aliases` checks the safe direction
    /// — that everything listed is accepted. This checks the DANGEROUS one: an
    /// alias added without a table row means a file naming that key both ways
    /// is never normalized, so it hard-fails the node with `duplicate field`.
    /// That is the fatal case this whole change exists to prevent, and it would
    /// arrive with every other test green.
    ///
    /// Scraped from source because serde aliases are not reflectable at
    /// runtime. #5130 will add and move many of these, which is exactly when a
    /// row is easiest to forget.
    #[test]
    fn every_serde_alias_is_listed_in_a_spelling_table() {
        let listed: BTreeSet<&str> = CONFIG_KEY_SPELLINGS
            .iter()
            .chain(GATEWAY_KEY_SPELLINGS.iter())
            .chain(GATEWAY_ADDRESS_KEY_SPELLINGS.iter())
            .flat_map(|group| group.iter().copied())
            .collect();

        let mut found = 0usize;
        for (file, source) in [
            ("config.rs", include_str!("config.rs")),
            ("config/secret.rs", include_str!("config/secret.rs")),
        ] {
            for (line_no, line) in source.lines().enumerate() {
                // Anywhere in the line: aliases share an attribute with
                // `default` / `rename` / `skip_serializing_if` as often as not.
                for occurrence in line.split("alias = \"").skip(1) {
                    let Some(spelling) = occurrence.split('"').next() else {
                        continue;
                    };
                    // Skip the illustrative `alias = "..."` in prose.
                    // `_` included deliberately: every alias #5130 adds is
                    // the UNDERSCORED spelling of a key it flips to kebab, so
                    // excluding them would blind this guard in exactly the
                    // scenario its rustdoc names. The illustrative
                    // `alias = "..."` in prose is still skipped, by the `.`.
                    if spelling.is_empty()
                        || !spelling.chars().all(|c| {
                            c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_'
                        })
                    {
                        continue;
                    }
                    found += 1;
                    assert!(
                        listed.contains(spelling),
                        "{file}:{} declares `alias = \"{spelling}\"` but no \
                         spelling table lists it, so a config naming that key \
                         both ways would refuse to start instead of being \
                         resolved",
                        line_no + 1
                    );
                }
            }
        }
        // A floor, so a scraper that silently stops matching cannot pass by
        // finding nothing. Every group contributes at least one alias.
        let expected = CONFIG_KEY_SPELLINGS.len()
            + GATEWAY_KEY_SPELLINGS.len()
            + GATEWAY_ADDRESS_KEY_SPELLINGS.len();
        assert!(
            found >= expected,
            "scraped only {found} aliases but {expected} spelling groups exist \
             — the scraper has probably stopped matching the attribute format"
        );
    }

    /// `gateways.toml` is hand-edited by operators too, and its `public_key`
    /// has no serde default — spelling it hyphenated gave `missing field
    /// public_key` and a node that would not start. The key is still WRITTEN
    /// underscored: the same format is served by the remote gateway index, so
    /// renaming it is a wire change (unlike accepting a second spelling).
    #[test]
    fn gateways_toml_public_key_is_accepted_in_both_spellings() {
        for key in ["public_key", "public-key"] {
            let doc = format!(
                "[[gateways]]\naddress = {{ host = \"gw1.freenet.org\", port = 31337 }}\n\
                 {key} = \"/tmp/freenet-5124/vega.pub\"\n"
            );
            let gateways: Gateways = toml::from_str(&doc)
                .unwrap_or_else(|e| panic!("`{key}` must be accepted in gateways.toml: {e}"));
            assert_eq!(
                gateways.gateways[0].public_key_path,
                PathBuf::from("/tmp/freenet-5124/vega.pub"),
                "{key}"
            );
        }
    }

    #[test]
    fn otel_args_default_is_off_and_endpointless() {
        // The new pipeline exports nothing yet, so shipping it on would be a
        // behavior change. Operators opt in explicitly.
        let args = OtelArgs::default();
        assert_eq!(
            args.enabled, None,
            "otel-telemetry-enabled unset must stay None so an explicit \
             --otel-telemetry-enabled=false can override config.toml"
        );
        assert_eq!(args.endpoint, None, "no implicit collector");
        assert_eq!(
            args.auth_mode.unwrap_or_default(),
            OtelAuthMode::Disabled,
            "auth must default off: pointing the exporter at a collector must \
             not ship a signed assertion of this node's identity unasked"
        );
    }

    #[test]
    fn otel_auth_mode_parses_from_cli_and_file() {
        use clap::Parser;
        let none = ConfigArgs::try_parse_from(["freenet"]).expect("bare parse");
        assert_eq!(none.otel.auth_mode, None, "unset on the CLI stays None");
        let off = ConfigArgs::try_parse_from(["freenet", "--otel-auth-mode", "disabled"])
            .expect("disabled parse");
        assert_eq!(off.otel.auth_mode, Some(OtelAuthMode::Disabled));
        let on = ConfigArgs::try_parse_from(["freenet", "--otel-auth-mode", "freenet"])
            .expect("freenet parse");
        assert_eq!(on.otel.auth_mode, Some(OtelAuthMode::Freenet));

        // The file spelling is the lowercase variant name.
        let cfg: OtelConfig = toml::from_str("otel-auth-mode = \"disabled\"").unwrap();
        assert_eq!(cfg.auth_mode, OtelAuthMode::Disabled);
        let cfg: OtelConfig = toml::from_str("").unwrap();
        assert_eq!(
            cfg.auth_mode,
            OtelAuthMode::Disabled,
            "absent key -> default"
        );
    }

    #[test]
    fn otel_flag_parses_from_cli() {
        use clap::Parser;
        let none = ConfigArgs::try_parse_from(["freenet"]).expect("bare parse");
        assert_eq!(none.otel.enabled, None, "no flag -> unset, not false");
        let set = ConfigArgs::try_parse_from(["freenet", "--otel-telemetry-enabled"])
            .expect("flag parse");
        assert_eq!(
            set.otel.enabled,
            Some(true),
            "--otel-telemetry-enabled -> on"
        );
        // Explicit `=false` must parse and mean false. Without this form the flag
        // would be a bare ArgAction::SetTrue, and clap turns ANY value of the bound
        // env var — including "false" — into true.
        let off = ConfigArgs::try_parse_from(["freenet", "--otel-telemetry-enabled=false"])
            .expect("explicit false parse");
        assert_eq!(
            off.otel.enabled,
            Some(false),
            "--otel-telemetry-enabled=false -> off"
        );
        let with_ep = ConfigArgs::try_parse_from([
            "freenet",
            "--otel-endpoint",
            "http://collector.example:4318",
        ])
        .expect("endpoint parse");
        assert_eq!(
            with_ep.otel.endpoint.as_deref(),
            Some("http://collector.example:4318")
        );
    }

    /// C1 regression: the round-trip guard test above only round-trips the
    /// serializer's OWN output, so a key-shape mismatch (nested `[otel]`
    /// table vs. the flat keys the design spec and AGENTS.md document) is
    /// invisible to it. Write the literal documented `config.toml` text and
    /// confirm the flat keys actually parse into `Config::otel`.
    #[tokio::test]
    async fn otel_flat_config_toml_keys_are_honored() {
        let temp_dir = tempfile::tempdir().unwrap();

        // Base build to create the on-disk secrets + a valid config.toml for
        // every OTHER field (all of them are `#[serde(flatten)]`d scalars, so
        // this baseline has no `[table]` headers at all).
        clap_bare_args(temp_dir.path()).build().await.unwrap();
        let base = tokio::fs::read_to_string(local_config_toml(temp_dir.path()))
            .await
            .unwrap();

        // Strip whatever otel shape build() just wrote (pre-fix: a nested
        // `[otel]` header + its two keys; post-fix: the two flat keys) so the
        // literal lines appended below are unambiguous root-level keys.
        let base: String = base
            .lines()
            .filter(|line| {
                *line != "[otel]"
                    && !line.starts_with("otel-telemetry-enabled")
                    && !line.starts_with("otel-endpoint")
            })
            .map(|line| format!("{line}\n"))
            .collect();

        // The literal config.toml the design spec (Configuration table) and
        // AGENTS.md document: flat keys at the file root, no `[otel]` table.
        let literal = format!(
            "{base}otel-telemetry-enabled = true\notel-endpoint = \"http://collector.example:4318\"\n"
        );
        std::fs::write(local_config_toml(temp_dir.path()), literal).unwrap();

        let rebuilt = clap_bare_args(temp_dir.path()).build().await.unwrap();
        assert!(
            rebuilt.otel.enabled,
            "documented flat `otel-telemetry-enabled` key must be honored"
        );
        assert_eq!(
            rebuilt.otel.endpoint.as_deref(),
            Some("http://collector.example:4318"),
            "documented flat `otel-endpoint` key must be honored"
        );
    }

    #[tokio::test]
    async fn otel_cli_false_overrides_a_config_file_that_says_true() {
        // The off switch has to work: an operator who exports to a collector
        // and then needs it stopped must be able to do it from the command
        // line without editing config.toml. `Some(false)` from the CLI beats
        // the file; `None` (flag absent) lets the file's `true` through.
        let temp_dir = tempfile::tempdir().unwrap();
        clap_bare_args(temp_dir.path()).build().await.unwrap();
        let path = local_config_toml(temp_dir.path());
        let base = tokio::fs::read_to_string(&path).await.unwrap();
        let base: String = base
            .lines()
            .filter(|line| !line.starts_with("otel-telemetry-enabled"))
            .map(|line| format!("{line}\n"))
            .collect();
        std::fs::write(&path, format!("{base}otel-telemetry-enabled = true\n")).unwrap();

        // Flag absent first: build() rewrites config.toml, so the negative
        // case has to run last or it would overwrite the seed.
        let inherited = clap_bare_args(temp_dir.path()).build().await.unwrap();
        assert!(
            inherited.otel.enabled,
            "with the flag absent, config.toml's `true` must still win"
        );

        let mut args = clap_bare_args(temp_dir.path());
        args.otel.enabled = Some(false);
        assert!(
            !args.build().await.unwrap().otel.enabled,
            "--otel-telemetry-enabled=false must override config.toml"
        );
    }

    /// `--telemetry-enabled` takes an optional value given with `=`: bare means
    /// on, `=true`/`=false` say which. `require_equals` keeps the bare form
    /// from swallowing the token after it, so `--telemetry-enabled local`
    /// still reads `local` as the mode, as it did when the flag took no value.
    #[test]
    fn telemetry_flag_accepts_a_value_and_stays_usable_bare() {
        use clap::Parser;
        for (argv, want) in [
            (&["freenet", "--telemetry-enabled"][..], true),
            (&["freenet", "--telemetry-enabled=true"][..], true),
            (&["freenet", "--telemetry-enabled=false"][..], false),
        ] {
            let parsed = ConfigArgs::try_parse_from(argv)
                .unwrap_or_else(|e| panic!("{argv:?} must parse: {e}"));
            assert_eq!(parsed.telemetry.enabled, Some(want), "{argv:?}");
        }
        let followed = ConfigArgs::try_parse_from(["freenet", "--telemetry-enabled", "local"])
            .expect("a bare flag followed by the mode must parse");
        assert_eq!(followed.telemetry.enabled, Some(true));
        assert!(
            matches!(followed.mode, Some(OperationMode::Local)),
            "the token after a bare --telemetry-enabled is the mode, not its value"
        );
        let then_flag = ConfigArgs::try_parse_from([
            "freenet",
            "--telemetry-enabled",
            "--telemetry-endpoint",
            "http://collector.example:4318",
        ])
        .expect("a bare flag followed by another flag must parse");
        assert_eq!(then_flag.telemetry.enabled, Some(true));
        assert_eq!(
            then_flag.telemetry.endpoint.as_deref(),
            Some("http://collector.example:4318")
        );
        // The value must be attached with `=`. A space-separated `false` is
        // not this flag's value (here it is rejected as the mode), so it can
        // never be read as an opt-out the operator did not get.
        let spaced = ConfigArgs::try_parse_from(["freenet", "--telemetry-enabled", "false"]);
        assert!(
            !matches!(&spaced, Ok(args) if args.telemetry.enabled == Some(false)),
            "`--telemetry-enabled false` must not parse as false: {spaced:?}"
        );
        // Unset stays `None`, so the file or the default decides. Checked on
        // the type: an unset flag on the command line is checked in the
        // child processes of the test below, where the env var is controlled.
        assert_eq!(TelemetryArgs::default().enabled, None);
    }

    /// The precedence with the default injected, so it is pinned under a
    /// default other than today's: with the default true, a file `true` and
    /// no file at all resolve alike, which hides a merge that only ever
    /// copies `false` from the file.
    #[test]
    fn telemetry_enabled_precedence_holds_under_either_default() {
        for default in [true, false] {
            for file in [None, Some(true), Some(false)] {
                for chosen in [None, Some(true), Some(false)] {
                    let want = chosen.or(file).unwrap_or(default);
                    assert_eq!(
                        resolve_telemetry_enabled(chosen, file, default),
                        want,
                        "chosen {chosen:?}, file {file:?}, default {default}"
                    );
                }
            }
            assert!(
                resolve_telemetry_enabled(None, Some(true), false),
                "a file `true` must turn telemetry on when the default is off"
            );
            assert!(
                !resolve_telemetry_enabled(None, Some(false), true),
                "a file `false` must turn telemetry off when the default is on"
            );
        }
    }

    /// Releases before `PRESENCE_CONFIG_FORMAT` wrote `telemetry-enabled =
    /// true` unconditionally, so in such a file `true` reads as unset whatever
    /// today's default is, and `false` is a choice. In a current file both are
    /// choices.
    #[test]
    fn a_legacy_telemetry_true_is_unset_and_false_is_a_choice() {
        for (format, value, unset) in [
            (LEGACY_CONFIG_FORMAT, true, true),
            (PRESENCE_CONFIG_FORMAT - 1, true, true),
            (LEGACY_CONFIG_FORMAT, false, false),
            (PRESENCE_CONFIG_FORMAT - 1, false, false),
            (PRESENCE_CONFIG_FORMAT, true, false),
            (PRESENCE_CONFIG_FORMAT, false, false),
        ] {
            let mut table = toml::Table::new();
            table.insert(TELEMETRY_ENABLED_KEY.into(), toml::Value::Boolean(value));
            let ctx = ConfigFileContext {
                format,
                effective_profile: MemoryProfile::Desktop,
                effective_is_gateway: false,
            };
            let keys = config_file_unset_keys(&table, &ctx);
            assert_eq!(
                keys.keys.iter().any(|k| k == TELEMETRY_ENABLED_KEY),
                unset,
                "format {format}, telemetry-enabled = {value}"
            );
            // Read as unset by the old-default rule itself, not because it
            // happens to equal today's default.
            assert_eq!(
                keys.stale.iter().any(|k| k == TELEMETRY_ENABLED_KEY),
                unset,
                "format {format}, telemetry-enabled = {value}: stale"
            );
        }
    }

    const TELEMETRY_CHILD_ENV: &str = "FREENET_TEST_TELEMETRY_ENABLED_CASE";
    const TELEMETRY_CHILD_TEST: &str =
        "config::tests::telemetry_enabled_precedence_is_cli_then_env_then_file_then_default";

    /// `telemetry-enabled` resolves CLI, then `FREENET_TELEMETRY_ENABLED`, then
    /// config.toml, then the default (true), in BOTH directions. An override
    /// toward off is saved over a stored `true`; one toward on never replaces
    /// a stored `false`. With nothing stored, the override is written only
    /// when it is not the default. While the default
    /// is true the file-`true` rows cannot tell the merge from the default;
    /// `telemetry_enabled_precedence_holds_under_either_default` covers that.
    ///
    /// Each case runs in a child process (a re-exec of the test binary filtered
    /// to this test) so `FREENET_TELEMETRY_ENABLED` is set or cleared there and
    /// no other test in this process sees it.
    ///
    /// Case fields: `file` (`none`, `true`, `false`, or `legacy-true` /
    /// `legacy-false`: a file below `PRESENCE_CONFIG_FORMAT`, whose `true` is
    /// the default every such release wrote), `env` (`unset`, `true`, `false`), `cli` (`absent`, `bare`,
    /// `=true`, `=false`), the resolved value, and the `telemetry-enabled` the
    /// node writes back (`-` for no key).
    #[tokio::test]
    async fn telemetry_enabled_precedence_is_cli_then_env_then_file_then_default() {
        if let Some(case) = std::env::var_os(TELEMETRY_CHILD_ENV) {
            let case = case.into_string().unwrap();
            let fields: Vec<&str> = case.split(',').collect();
            let [file, env, cli, expect, written] = fields[..] else {
                panic!("bad case {case:?}");
            };
            assert_eq!(
                std::env::var("FREENET_TELEMETRY_ENABLED").ok().as_deref(),
                (env != "unset").then_some(env),
                "{case}: the parent must set the environment of this child"
            );
            let temp_dir = tempfile::tempdir().unwrap();
            let dir = temp_dir.path().to_str().unwrap().to_string();
            let argv = |cli: &str| {
                let mut argv = vec![
                    "freenet".to_string(),
                    "local".to_string(),
                    format!("--config-dir={dir}"),
                    format!("--data-dir={dir}"),
                    format!("--log-dir={dir}"),
                ];
                match cli {
                    "absent" => {}
                    "bare" => argv.push("--telemetry-enabled".into()),
                    "=true" | "=false" => argv.push(format!("--telemetry-enabled{cli}")),
                    other => panic!("bad cli {other:?}"),
                }
                argv
            };
            let parse = |argv: Vec<String>| {
                <ConfigArgs as clap::Parser>::try_parse_from(argv)
                    .unwrap_or_else(|e| panic!("{case}: parse failed: {e}"))
            };
            // `freenet local` reads and writes its own file (#6779).
            let config_path = local_config_toml(temp_dir.path());
            if file != "none" {
                // A real file for every other setting, written by this build
                // with the CLI and environment ignored, then edited.
                let mut seed_args = parse(argv("absent"));
                seed_args.telemetry = Default::default();
                seed_args.build().await.unwrap();
                let mut table: toml::Table =
                    toml::from_str(&std::fs::read_to_string(&config_path).unwrap()).unwrap();
                let value = match file {
                    "true" => true,
                    "false" => false,
                    "legacy-true" | "legacy-false" => {
                        table.remove(CONFIG_FORMAT_KEY);
                        file == "legacy-true"
                    }
                    other => panic!("bad file {other:?}"),
                };
                table.insert("telemetry-enabled".into(), toml::Value::Boolean(value));
                std::fs::write(&config_path, toml::to_string(&table).unwrap()).unwrap();
            }
            let parsed = parse(argv(cli));
            if cli == "absent" && env == "unset" {
                assert_eq!(parsed.telemetry.enabled, None, "{case}: nothing chose");
            }
            let built = parsed.build().await.unwrap();
            assert_eq!(
                built.telemetry.enabled.to_string(),
                expect,
                "{case}: resolved telemetry.enabled"
            );
            let table: toml::Table =
                toml::from_str(&std::fs::read_to_string(&config_path).unwrap()).unwrap();
            assert_eq!(
                table
                    .get("telemetry-enabled")
                    .map_or("-".to_string(), ToString::to_string),
                written,
                "{case}: telemetry-enabled written to config.toml"
            );
            return;
        }
        let exe = if cfg!(target_os = "linux") {
            std::path::PathBuf::from("/proc/self/exe")
        } else {
            std::env::current_exe().expect("test binary path")
        };
        // file, env, cli, resolved, written
        let cases = [
            // Default: off, and the flip release always writes `telemetry-enabled`
            // for rollback safety (#6516).
            "none,unset,absent,false,false",
            // The file alone, both ways.
            "true,unset,absent,true,true",
            "false,unset,absent,false,false",
            // A pre-format-3 file's `true` is the default those releases
            // wrote, not a choice: it resolves to the new default (off) and
            // writes `false`. Its `false` was always chosen and is kept.
            "legacy-true,unset,absent,false,false",
            "legacy-false,unset,absent,false,false",
            // Explicit CLI off on a legacy file.
            "legacy-true,unset,=false,false,false",
            // The CLI beats the file both ways. Toward on it is for this run
            // only: a stored opt-out is written back. Toward off it is saved.
            "false,unset,bare,true,false",
            "false,unset,=true,true,false",
            "true,unset,=false,false,false",
            "true,unset,bare,true,true",
            // The environment beats the file both ways, saved only toward off.
            "true,false,absent,false,false",
            "false,true,absent,true,false",
            // The environment and the file agree.
            "true,true,absent,true,true",
            "false,false,absent,false,false",
            // The environment alone: always written.
            "none,false,absent,false,false",
            "none,true,absent,true,true",
            // The CLI beats the environment.
            "none,false,=true,true,true",
            "none,false,bare,true,true",
            "none,true,=false,false,false",
        ];
        for case in cases {
            let env = case.split(',').nth(1).unwrap();
            let mut cmd = std::process::Command::new(&exe);
            cmd.args(["--exact", "--test-threads=1", TELEMETRY_CHILD_TEST])
                .env(TELEMETRY_CHILD_ENV, case);
            if env == "unset" {
                cmd.env_remove("FREENET_TELEMETRY_ENABLED");
            } else {
                cmd.env("FREENET_TELEMETRY_ENABLED", env);
            }
            let output = cmd.output().expect("re-exec the test binary");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "{case}: child failed.\nstdout:\n{stdout}\nstderr:\n{stderr}"
            );
            // libtest exits 0 when its filter matches nothing: fail closed on a
            // rename.
            assert!(
                stdout.contains("1 passed"),
                "the child must have run {TELEMETRY_CHILD_TEST}.\nstdout:\n{stdout}"
            );
        }
    }

    #[tokio::test]
    async fn test_serde_config_args() {
        // Use tempfile for a guaranteed-writable directory (avoids CI permission issues on /tmp)
        let temp_dir = tempfile::tempdir().unwrap();
        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        let cfg = args.build().await.unwrap();
        let serialized = toml::to_string(&cfg).unwrap();
        let _: Config = toml::from_str(&serialized).unwrap();
    }

    #[tokio::test]
    async fn max_hosting_storage_defaults_to_ram_scaled_clamped() {
        let temp_dir = tempfile::tempdir().unwrap();
        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        let cfg = args.build().await.unwrap();
        // The default is now capability-relative (RAM-scaled, #4642 A2), not a
        // flat 1 GiB. It must resolve to the hosting cache's single-source-of-
        // truth default and land within the documented clamp range on any host.
        // Reference the constants rather than hardcoded byte values so this test
        // never drifts from the clamp.
        let min = crate::ring::MIN_DEFAULT_HOSTING_BUDGET_BYTES;
        let max = crate::ring::DEFAULT_MAX_HOSTING_DISK_BYTES;
        assert_eq!(
            cfg.max_hosting_storage,
            crate::ring::DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES,
            "default max_hosting_storage should resolve to the hosting cache's \
             single-source-of-truth disk-sized default budget"
        );
        assert!(
            (min..=max).contains(&cfg.max_hosting_storage),
            "default budget {} must be within the [{min}, {max}] range",
            cfg.max_hosting_storage
        );
    }

    /// Hosted mode (P2 of #4381) is OFF unless explicitly enabled. This is the
    /// inert-by-default guarantee: a node built with no hosted-mode flag never
    /// honors a user token and stays single-user.
    #[tokio::test]
    async fn hosted_mode_defaults_to_off() {
        let temp_dir = tempfile::tempdir().unwrap();
        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        let cfg = args.build().await.unwrap();
        assert!(
            !cfg.ws_api.hosted_mode,
            "hosted_mode must default to false (inert unless explicitly enabled)"
        );
    }

    /// Build a `ConfigArgs` rooted at `dir` in the given mode. Shared by the
    /// #4968 event-log default tests so each case differs only in what it sets.
    fn event_log_args(dir: &std::path::Path, mode: OperationMode) -> ConfigArgs {
        super::event_log_test_args(dir, mode)
    }

    /// #4968: a network-mode node (what end users run) must NOT write the local
    /// diagnostic event log by default. On a live 0.2.111 peer that log was
    /// ~61 MiB/hour of appends and 95% of every fsync the process issued.
    #[tokio::test]
    async fn event_log_defaults_off_in_network_mode() {
        let temp_dir = tempfile::tempdir().unwrap();
        let cfg = event_log_args(temp_dir.path(), OperationMode::Network)
            .build()
            .await
            .unwrap();
        assert!(
            !cfg.event_log_enabled(),
            "network mode must default to event log OFF"
        );
    }

    /// #4968: local mode is a single-node dev mode where the log is the point,
    /// and `fdev verify-state` consumes `_EVENT_LOG_LOCAL`. It stays ON.
    #[tokio::test]
    async fn event_log_defaults_on_in_local_mode() {
        let temp_dir = tempfile::tempdir().unwrap();
        let cfg = event_log_args(temp_dir.path(), OperationMode::Local)
            .build()
            .await
            .unwrap();
        assert!(
            cfg.event_log_enabled(),
            "local mode must default to event log ON so fdev verify-state keeps working"
        );
    }

    /// An explicit setting overrides the mode-dependent default in BOTH
    /// directions — on for a network node we operate, off for a local one.
    #[tokio::test]
    async fn event_log_explicit_setting_overrides_mode_default() {
        let on_dir = tempfile::tempdir().unwrap();
        let mut on = event_log_args(on_dir.path(), OperationMode::Network);
        on.enable_event_log = Some(true);
        assert!(
            on.build().await.unwrap().event_log_enabled(),
            "explicit true must enable the log on a network node"
        );

        let off_dir = tempfile::tempdir().unwrap();
        let mut off = event_log_args(off_dir.path(), OperationMode::Local);
        off.enable_event_log = Some(false);
        assert!(
            !off.build().await.unwrap().event_log_enabled(),
            "explicit false must disable the log even in local mode"
        );
    }

    /// Regression (#4968, the #3890/#4275 silent-revert class): building twice
    /// against the SAME config dir must not flip local mode's default off.
    ///
    /// The first build persists a `config.toml`. Because `enable_event_log` is
    /// `None` it is `skip_serializing_if`-omitted, so that file is byte-identical
    /// in this respect to one written by a pre-#4968 release. If the merge step
    /// treated the absent key as an explicit `false`, the second build would
    /// silently strip the event log from every upgrading local-mode node and
    /// break `fdev verify-state`. It must still resolve to ON.
    #[tokio::test]
    async fn event_log_absent_config_key_does_not_pin_local_mode_off() {
        let temp_dir = tempfile::tempdir().unwrap();

        let first = event_log_args(temp_dir.path(), OperationMode::Local)
            .build()
            .await
            .unwrap();
        assert!(first.event_log_enabled(), "precondition: first build is ON");

        let persisted = tokio::fs::read_to_string(local_config_toml(temp_dir.path()))
            .await
            .expect("first build must persist a config.toml");
        assert!(
            !persisted.contains("enable-event-log"),
            "precondition: an unset event-log flag must be omitted from config.toml, \
             otherwise this test is not exercising the pre-#4968 upgrade shape. Got:\n{persisted}"
        );

        let second = event_log_args(temp_dir.path(), OperationMode::Local)
            .build()
            .await
            .unwrap();
        assert!(
            second.event_log_enabled(),
            "a config.toml with no enable-event-log key must NOT pin local mode to OFF"
        );
    }

    /// The opposite direction of the merge: an operator who sets
    /// `enable-event-log = true` in config.toml (rather than passing the CLI
    /// flag every start) must have it honored on the next boot.
    #[tokio::test]
    async fn event_log_persisted_true_is_honored_on_reboot() {
        let temp_dir = tempfile::tempdir().unwrap();

        let mut args = event_log_args(temp_dir.path(), OperationMode::Network);
        args.enable_event_log = Some(true);
        assert!(args.build().await.unwrap().event_log_enabled());

        let persisted = tokio::fs::read_to_string(temp_dir.path().join("config.toml"))
            .await
            .unwrap();
        assert!(
            persisted.contains("enable-event-log"),
            "an explicit setting must be written to config.toml. Got:\n{persisted}"
        );

        // Reboot with NO CLI flag: the persisted value must survive.
        let rebooted = event_log_args(temp_dir.path(), OperationMode::Network)
            .build()
            .await
            .unwrap();
        assert!(
            rebooted.event_log_enabled(),
            "enable-event-log = true in config.toml must survive a reboot without the CLI flag"
        );
    }

    /// `--enable-event-log` uses clap's `num_args = 0..=1` +
    /// `default_missing_value` form, which is easy to get subtly wrong (a bare
    /// flag silently parsing as `None`, or `=false` being rejected). The
    /// identical `--hosted-mode` pattern carries the same test for that reason.
    ///
    /// Without this, every other event-log test would still pass while the
    /// operator-facing flag did nothing — the tests set the field directly.
    #[test]
    fn enable_event_log_cli_accepts_bare_flag_and_explicit_value() {
        use clap::Parser;

        // The arg also reads FREENET_ENABLE_EVENT_LOG via clap's `env`. Clear it
        // for the duration of this test so the runner's environment can't mask
        // the CLI-form assertions, then restore it.
        let saved = std::env::var_os("FREENET_ENABLE_EVENT_LOG");
        // SAFETY: this is the only test that touches FREENET_ENABLE_EVENT_LOG,
        // and it restores the prior value below; nextest per-process isolation
        // means no other thread observes the transient unset.
        unsafe {
            std::env::remove_var("FREENET_ENABLE_EVENT_LOG");
        }

        // Absent => None, so the mode-dependent default applies.
        let absent = ConfigArgs::try_parse_from(["freenet"]).expect("bare argv should parse");
        assert_eq!(
            absent.enable_event_log, None,
            "an absent flag must stay None so the mode default can apply"
        );

        // Bare `--enable-event-log` => Some(true) via default_missing_value.
        let bare = ConfigArgs::try_parse_from(["freenet", "--enable-event-log"])
            .expect("bare --enable-event-log should parse");
        assert_eq!(
            bare.enable_event_log,
            Some(true),
            "bare --enable-event-log must mean Some(true)"
        );

        // `--enable-event-log=false` => Some(false), the explicit opt-out.
        let explicit_false = ConfigArgs::try_parse_from(["freenet", "--enable-event-log=false"])
            .expect("--enable-event-log=false should parse");
        assert_eq!(
            explicit_false.enable_event_log,
            Some(false),
            "--enable-event-log=false must mean Some(false)"
        );

        // Space-separated value form.
        let spaced = ConfigArgs::try_parse_from(["freenet", "--enable-event-log", "true"])
            .expect("--enable-event-log true should parse");
        assert_eq!(
            spaced.enable_event_log,
            Some(true),
            "--enable-event-log true must mean Some(true)"
        );

        // SAFETY: restoring the value captured above; same rationale as the
        // remove_var at the top of this test.
        unsafe {
            if let Some(v) = saved {
                std::env::set_var("FREENET_ENABLE_EVENT_LOG", v);
            }
        }
    }

    /// `compile-isolation` defaults to `enforce`, and a mode counts as chosen
    /// only when it was set: unset everywhere, the setting is `None` and the
    /// built config runs `enforce`. `off`, `dry-run` and `enforce` stay
    /// selectable from config.toml, the CLI flag and the environment.
    #[tokio::test]
    async fn compile_isolation_defaults_to_enforce_and_every_mode_stays_selectable() {
        assert_eq!(
            CompileIsolationMode::default(),
            CompileIsolationMode::Enforce
        );

        // A config.toml without the key.
        let without_key = || {
            let mut table: toml::Table = toml::from_str(RELEASED_CONFIG_TOML).unwrap();
            table.remove("compile-isolation");
            table.remove("compile_isolation");
            table
        };
        let unset: Config = toml::from_str(&toml::to_string(&without_key()).unwrap()).unwrap();
        assert_eq!(unset.compile_isolation, None);
        assert_eq!(
            unset.compile_isolation_mode(),
            CompileIsolationMode::Enforce
        );
        assert_eq!(unset.config_format, LEGACY_CONFIG_FORMAT);

        let modes = [
            ("off", CompileIsolationMode::Off),
            ("dry-run", CompileIsolationMode::DryRun),
            ("enforce", CompileIsolationMode::Enforce),
        ];
        for (text, want) in modes {
            let mut table = without_key();
            table.insert("compile-isolation".into(), toml::Value::String(text.into()));
            let cfg: Config = toml::from_str(&toml::to_string(&table).unwrap()).unwrap();
            assert_eq!(cfg.compile_isolation, Some(want), "config.toml `{text}`");

            let args = <ConfigArgs as clap::Parser>::try_parse_from([
                "freenet",
                "--compile-isolation",
                text,
            ])
            .unwrap_or_else(|e| panic!("--compile-isolation {text}: {e}"));
            assert_eq!(
                args.compile_isolation,
                Some(want),
                "--compile-isolation {text}"
            );
        }

        // The environment: `compile_isolation_env_var_selects_each_mode`.

        // Built with nothing set: enforce, not recorded as a choice, and not
        // written to config.toml. Built with a mode: that mode, written.
        for mode in [
            None,
            Some(CompileIsolationMode::Off),
            Some(CompileIsolationMode::DryRun),
            Some(CompileIsolationMode::Enforce),
        ] {
            let temp_dir = tempfile::tempdir().unwrap();
            let mut args = clap_bare_args(temp_dir.path());
            args.compile_isolation = mode;
            let built = args.build().await.unwrap();
            assert_eq!(built.compile_isolation, mode);
            assert_eq!(built.compile_isolation_mode(), mode.unwrap_or_default());
            assert_eq!(built.config_format, CONFIG_FORMAT);
            let file: toml::Table = toml::from_str(
                &std::fs::read_to_string(local_config_toml(temp_dir.path())).unwrap(),
            )
            .unwrap();
            assert_eq!(
                file.contains_key("compile-isolation"),
                mode.is_some(),
                "{mode:?}: the key is written only for a chosen mode"
            );
        }
    }

    const COMPILE_ISOLATION_CHILD_ENV: &str = "FREENET_TEST_COMPILE_ISOLATION_EXPECT";
    const COMPILE_ISOLATION_CHILD_TEST: &str =
        "config::tests::compile_isolation_env_var_selects_each_mode";

    /// FREENET_COMPILE_ISOLATION selects each mode, and an unset variable is
    /// no choice. The variable is set only in a child process (a re-exec of
    /// the test binary filtered to this test), so no test in this process sees
    /// it. The child also builds the config and checks what is written back.
    #[tokio::test]
    async fn compile_isolation_env_var_selects_each_mode() {
        if let Some(expect) = std::env::var_os(COMPILE_ISOLATION_CHILD_ENV) {
            let want = match expect.to_str() {
                Some("unset") => None,
                Some("off") => Some(CompileIsolationMode::Off),
                Some("dry-run") => Some(CompileIsolationMode::DryRun),
                Some("enforce") => Some(CompileIsolationMode::Enforce),
                other => panic!("unexpected {other:?}"),
            };
            let parsed = <ConfigArgs as clap::Parser>::try_parse_from(["freenet"]).unwrap();
            assert_eq!(parsed.compile_isolation, want);
            let temp_dir = tempfile::tempdir().unwrap();
            let mut args = clap_bare_args(temp_dir.path());
            args.compile_isolation = parsed.compile_isolation;
            let built = args.build().await.unwrap();
            assert_eq!(built.compile_isolation, want);
            let file = std::fs::read_to_string(local_config_toml(temp_dir.path())).unwrap();
            let file: toml::Table = toml::from_str(&file).unwrap();
            assert_eq!(
                file.get("compile-isolation").and_then(|v| v.as_str()),
                want.map(|_| expect.to_str().unwrap())
            );
            return;
        }
        let exe = if cfg!(target_os = "linux") {
            std::path::PathBuf::from("/proc/self/exe")
        } else {
            std::env::current_exe().expect("test binary path")
        };
        for value in ["unset", "off", "dry-run", "enforce"] {
            let mut cmd = std::process::Command::new(&exe);
            cmd.args(["--exact", "--test-threads=1", COMPILE_ISOLATION_CHILD_TEST])
                .env(COMPILE_ISOLATION_CHILD_ENV, value);
            if value == "unset" {
                cmd.env_remove("FREENET_COMPILE_ISOLATION");
            } else {
                cmd.env("FREENET_COMPILE_ISOLATION", value);
            }
            let output = cmd.output().expect("re-exec the test binary");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "FREENET_COMPILE_ISOLATION={value}: child failed.\nstdout:\n{stdout}\nstderr:\n{stderr}"
            );
            // libtest exits 0 when its filter matches nothing: fail closed on a
            // rename.
            assert!(
                stdout.contains("1 passed"),
                "the child must have run {COMPILE_ISOLATION_CHILD_TEST}.\nstdout:\n{stdout}"
            );
        }
    }

    /// Only an `off` from a format-1 file reads as unset. A later format bump
    /// must not reach back: a format-2 (or format-3) `off` was written only
    /// because the operator chose it.
    #[test]
    fn only_a_format_1_off_reads_as_the_old_default() {
        use CompileIsolationMode::{DryRun, Enforce, Off};
        // Today, and under hypothetical later formats.
        for current in [CONFIG_FORMAT, CONFIG_FORMAT + 1, CONFIG_FORMAT + 2] {
            assert_eq!(
                file_compile_isolation(Some(Off), LEGACY_CONFIG_FORMAT, current),
                (None, true),
                "format-1 off, current {current}"
            );
            // Format 2 is the first that wrote `compile-isolation` only when
            // chosen.
            for file in 2..=current {
                assert_eq!(
                    file_compile_isolation(Some(Off), file, current),
                    (Some(Off), false),
                    "format-{file} off is a choice, current {current}"
                );
            }
            for file in LEGACY_CONFIG_FORMAT..=current {
                for mode in [DryRun, Enforce] {
                    assert_eq!(
                        file_compile_isolation(Some(mode), file, current),
                        (Some(mode), false)
                    );
                }
                assert_eq!(file_compile_isolation(None, file, current), (None, false));
            }
        }
    }

    /// Reading a format-1 `off` as the default logs one info line naming the
    /// file and how to keep `off`. A mode from the CLI makes the file value
    /// irrelevant, so there is nothing to report.
    #[tokio::test(flavor = "current_thread")]
    async fn a_legacy_off_read_as_the_default_is_logged_once_with_how_to_keep_off() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = local_config_toml(temp_dir.path());
        clap_bare_args(temp_dir.path()).build().await.unwrap();
        let write_legacy_off = || {
            let mut file: toml::Table =
                toml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            file.remove("config-format");
            file.insert("compile-isolation".into(), "off".into());
            std::fs::write(&path, toml::to_string(&file).unwrap()).unwrap();
        };
        let notes = |logs: &[String]| {
            logs.iter()
                .filter(|l| l.starts_with("INFO") && l.contains("before config format 2"))
                .cloned()
                .collect::<Vec<_>>()
        };

        // `build()` itself logs nothing (it runs before the logger exists in
        // the binary) and records the decision instead.
        write_legacy_off();
        let (logs, guard) = crate::util::test_log_capture::install();
        let migrated = clap_bare_args(temp_dir.path()).build().await.unwrap();
        drop(guard);
        assert!(
            notes(&logs.lock().unwrap()).is_empty(),
            "build() must not log this: production has no subscriber yet"
        );
        assert!(migrated.compile_isolation_legacy_off);

        // The replay after the logger reports it once, naming the file and how to
        // keep `off`.
        let (logs, guard) = crate::util::test_log_capture::install();
        migrated.log_config_file_notes();
        drop(guard);
        let logs = logs.lock().unwrap().clone();
        let noted = notes(&logs);
        assert_eq!(noted.len(), 1, "{logs:?}");
        for needle in [
            "config.toml",
            "--compile-isolation off",
            "FREENET_COMPILE_ISOLATION=off",
            &format!("config-format = {CONFIG_FORMAT}"),
            "enforce",
            if cfg!(target_os = "linux") {
                "now follows the default"
            } else {
                "no effect on this platform"
            },
        ] {
            assert!(noted[0].contains(needle), "`{needle}` in {:?}", noted[0]);
        }

        // Migrated: the next start has nothing to report.
        let steady = clap_bare_args(temp_dir.path()).build().await.unwrap();
        assert!(!steady.compile_isolation_legacy_off);
        let (logs, guard) = crate::util::test_log_capture::install();
        steady.log_config_file_notes();
        drop(guard);
        let steady_logs = logs.lock().unwrap().clone();
        assert!(steady_logs.is_empty(), "{steady_logs:?}");

        // A chosen mode on the command line wins over the file: nothing to say.
        write_legacy_off();
        let mut args = clap_bare_args(temp_dir.path());
        args.compile_isolation = Some(CompileIsolationMode::DryRun);
        assert!(!args.build().await.unwrap().compile_isolation_legacy_off);
    }

    /// A failed rewrite is reported after the logger, and only then.
    #[test]
    fn a_failed_config_rewrite_is_reported_by_the_post_logger_notes() {
        let mut cfg: Config = toml::from_str(RELEASED_CONFIG_TOML).unwrap();
        cfg.persist_failed = Some("read-only file system".into());
        let (logs, guard) = crate::util::test_log_capture::install();
        cfg.log_config_file_notes();
        drop(guard);
        let logs = logs.lock().unwrap().clone();
        assert!(
            logs.iter().any(|l| l.starts_with("WARN")
                && l.contains("could not rewrite config.toml")
                && l.contains("read-only file system")),
            "{logs:?}"
        );
    }

    /// The config.toml notes must be CALLED from `run_node`, at statement
    /// position, after `set_logger`: `build()` only records them, and the
    /// legacy-off note fires on one boot.
    #[test]
    fn config_file_notes_are_reported_after_the_logger_in_run_node() {
        let main_src = include_str!("bin/freenet.rs");
        let run_node = extract_fn_body(
            main_src,
            "fn run_node(config_args: ConfigArgs) -> anyhow::Result<()>",
        );
        let at_statement = |needle: &str| {
            run_node
                .match_indices(needle)
                .find(|(i, _)| {
                    let line_start = run_node[..*i].rfind('\n').map_or(0, |n| n + 1);
                    run_node[line_start..*i].trim().is_empty()
                })
                .map(|(i, _)| i)
                .unwrap_or_else(|| {
                    panic!("run_node does not call `{needle}` at statement position")
                })
        };
        let logger = at_statement("freenet::config::set_logger(");
        let report = at_statement("config.log_config_file_notes();");
        let node = at_statement("run(config).await");
        assert!(
            logger < report && report < node,
            "log_config_file_notes must run after set_logger (or its warnings have no \
             subscriber) and before the node starts"
        );
    }

    /// In local mode (no gateways.toml save), a config.toml rewrite that fails
    /// because the dir and file are read-only must not stop the node starting:
    /// the legacy `off` is still read as the default, the node runs with the
    /// resolved config, the failure is recorded, and the file is left as it
    /// was. Covers the config.toml rewrite only.
    #[cfg(unix)]
    #[tokio::test]
    async fn local_mode_tolerates_a_config_toml_rewrite_failure_in_a_read_only_dir() {
        use std::os::unix::fs::PermissionsExt;
        let temp_dir = tempfile::tempdir().unwrap();
        let path = local_config_toml(temp_dir.path());
        clap_bare_args(temp_dir.path()).build().await.unwrap();
        let mut file: toml::Table =
            toml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        file.remove("config-format");
        file.insert("compile-isolation".into(), "off".into());
        let legacy = toml::to_string(&file).unwrap();
        std::fs::write(&path, &legacy).unwrap();
        let set_mode = |p: &std::path::Path, mode: u32| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        // The directory the local-mode node writes its config to (#6779).
        let config_dir = path.parent().unwrap().to_path_buf();
        set_mode(&path, 0o444);
        set_mode(&config_dir, 0o555);
        // Root ignores the modes, and then there is nothing to test.
        let writable = std::fs::File::create(config_dir.join("probe")).is_ok();
        let built = clap_bare_args(temp_dir.path()).build().await;
        let after = std::fs::read_to_string(&path).unwrap();
        set_mode(&config_dir, 0o755);
        set_mode(&path, 0o644);
        if writable {
            return;
        }
        let built = built.expect("a read-only config dir must not fail the build");
        assert!(
            built.persist_failed.is_some(),
            "the failed rewrite is recorded for the post-logger report"
        );
        assert_eq!(built.compile_isolation, None);
        assert_eq!(
            built.compile_isolation_mode(),
            CompileIsolationMode::Enforce
        );
        assert_eq!(after, legacy, "the file is left as it was");
    }

    /// Every release before config format 2 wrote `compile-isolation = "off"`
    /// (the old default) whether or not the operator chose it. Such a file is
    /// read as unset, so the node takes today's default, and is rewritten
    /// without the key. An `off` chosen after that is kept across restarts, and
    /// a legacy `dry-run` or `enforce` (never a default) is kept.
    #[tokio::test]
    async fn a_legacy_saved_off_is_the_old_default_and_a_new_off_sticks() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = local_config_toml(temp_dir.path());
        let read =
            || -> toml::Table { toml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap() };
        // Write the file as an older release left it: the key set, no format.
        let write_legacy = |mode: &str| {
            let mut file = read();
            file.remove("config-format");
            file.insert("compile-isolation".into(), toml::Value::String(mode.into()));
            std::fs::write(&path, toml::to_string(&file).unwrap()).unwrap();
        };
        clap_bare_args(temp_dir.path()).build().await.unwrap();

        write_legacy("off");
        let built = clap_bare_args(temp_dir.path()).build().await.unwrap();
        assert_eq!(built.compile_isolation, None);
        assert_eq!(
            built.compile_isolation_mode(),
            CompileIsolationMode::Enforce
        );
        let file = read();
        assert!(!file.contains_key("compile-isolation"), "{file:?}");
        assert_eq!(
            file.get("config-format").and_then(|v| v.as_integer()),
            Some(i64::from(CONFIG_FORMAT))
        );
        // Restarting changes nothing.
        let again = clap_bare_args(temp_dir.path()).build().await.unwrap();
        assert_eq!(again.compile_isolation, None);

        // The operator now chooses `off` (here on the command line); it is
        // written in format 2 and kept by a bare restart.
        let mut args = clap_bare_args(temp_dir.path());
        args.compile_isolation = Some(CompileIsolationMode::Off);
        args.build().await.unwrap();
        assert_eq!(
            read().get("compile-isolation").and_then(|v| v.as_str()),
            Some("off")
        );
        let restarted = clap_bare_args(temp_dir.path()).build().await.unwrap();
        assert_eq!(restarted.compile_isolation, Some(CompileIsolationMode::Off));
        assert_eq!(
            restarted.compile_isolation_mode(),
            CompileIsolationMode::Off
        );

        // A legacy `dry-run` or `enforce` was a choice and is kept.
        for (text, want) in [
            ("dry-run", CompileIsolationMode::DryRun),
            ("enforce", CompileIsolationMode::Enforce),
        ] {
            write_legacy(text);
            let built = clap_bare_args(temp_dir.path()).build().await.unwrap();
            assert_eq!(built.compile_isolation, Some(want), "legacy `{text}`");
            let file = read();
            assert_eq!(
                file.get("compile-isolation").and_then(|v| v.as_str()),
                Some(text)
            );
            assert_eq!(
                file.get("config-format").and_then(|v| v.as_integer()),
                Some(i64::from(CONFIG_FORMAT)),
                "legacy `{text}` is rewritten in the current format"
            );
            let migrated = std::fs::read(&path).unwrap();
            clap_bare_args(temp_dir.path()).build().await.unwrap();
            assert_eq!(
                std::fs::read(&path).unwrap(),
                migrated,
                "legacy `{text}`: a second start leaves the file byte-identical"
            );
        }
    }

    /// When explicitly enabled, hosted mode resolves to `true` and survives a
    /// TOML round-trip (so it works from a config file, not just the CLI flag).
    #[tokio::test]
    async fn hosted_mode_explicit_true_round_trips() {
        let temp_dir = tempfile::tempdir().unwrap();
        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            ws_api: WebsocketApiArgs {
                hosted_mode: Some(true),
                ..Default::default()
            },
            ..Default::default()
        };
        let cfg = args.build().await.unwrap();
        assert!(
            cfg.ws_api.hosted_mode,
            "explicit --hosted-mode should resolve to true"
        );

        let serialized = toml::to_string(&cfg).unwrap();
        let reparsed: Config = toml::from_str(&serialized).unwrap();
        assert!(
            reparsed.ws_api.hosted_mode,
            "hosted_mode=true must survive a TOML serialize/deserialize round-trip"
        );
    }

    /// `--hosted-mode` is the operator switch for the feature, so it MUST work as
    /// a BARE flag (clap optional-value form), while staying `Option<bool>` so
    /// config-file/env layering can leave it unset. Asserts the three forms:
    ///   bare `--hosted-mode`        => Some(true)
    ///   `--hosted-mode=false`       => Some(false)
    ///   absent                      => None
    #[test]
    fn hosted_mode_cli_accepts_bare_flag_and_explicit_value() {
        use clap::Parser;

        // The arg also reads FREENET_HOSTED_MODE via clap's `env`. Clear it for
        // the duration of this test so the env of the test runner can't mask the
        // CLI-form assertions, then restore it.
        let saved = std::env::var_os("FREENET_HOSTED_MODE");
        // SAFETY: this is the only test that touches FREENET_HOSTED_MODE, and it
        // restores the prior value below; nextest per-process isolation means no
        // other thread observes the transient unset.
        unsafe {
            std::env::remove_var("FREENET_HOSTED_MODE");
        }

        // Bare `--hosted-mode` => Some(true) (default_missing_value).
        let bare = ConfigArgs::try_parse_from(["freenet", "--hosted-mode"])
            .expect("bare --hosted-mode should parse");
        assert_eq!(
            bare.ws_api.hosted_mode,
            Some(true),
            "bare --hosted-mode must mean Some(true)"
        );

        // `--hosted-mode=false` => Some(false) (explicit override off).
        let explicit_false = ConfigArgs::try_parse_from(["freenet", "--hosted-mode=false"])
            .expect("--hosted-mode=false should parse");
        assert_eq!(
            explicit_false.ws_api.hosted_mode,
            Some(false),
            "--hosted-mode=false must mean Some(false)"
        );

        // `--hosted-mode true` (space-separated value) => Some(true).
        let explicit_true = ConfigArgs::try_parse_from(["freenet", "--hosted-mode", "true"])
            .expect("--hosted-mode true should parse");
        assert_eq!(
            explicit_true.ws_api.hosted_mode,
            Some(true),
            "--hosted-mode true must mean Some(true)"
        );

        // Absent => None (so config-file/env can still supply the value, and
        // `build()` resolves None to false).
        let absent =
            ConfigArgs::try_parse_from(["freenet"]).expect("no hosted-mode flag should parse");
        assert_eq!(
            absent.ws_api.hosted_mode, None,
            "absent --hosted-mode must leave it None for config/env layering"
        );

        // Restore the env var for any other test in this process.
        // SAFETY: restores the value saved above; same single-test /
        // nextest-isolation rationale as the unset.
        unsafe {
            if let Some(v) = saved {
                std::env::set_var("FREENET_HOSTED_MODE", v);
            }
        }
    }

    /// `--quic-ignore-crash-breaker` works as a bare flag and with an explicit
    /// value. Only command-line forms, which clap prefers over the
    /// environment, so the test does not depend on or change the environment;
    /// the environment forms (including `1` and `0`) are tested in child
    /// processes by the binary's
    /// `quic_ignore_crash_breaker_prefers_the_command_line_over_the_environment`.
    #[test]
    fn quic_ignore_crash_breaker_accepts_a_bare_flag_and_a_value() {
        use clap::Parser;
        let parse = |argv: &[&str]| {
            ConfigArgs::try_parse_from(argv)
                .unwrap_or_else(|e| panic!("{argv:?} must parse: {e}"))
                .network_api
                .quic_ignore_crash_breaker
        };
        assert_eq!(
            parse(&["freenet", "--quic-ignore-crash-breaker"]),
            Some(true)
        );
        for (value, expected) in [
            ("true", true),
            ("false", false),
            ("1", true),
            ("off", false),
        ] {
            assert_eq!(
                parse(&["freenet", &format!("--quic-ignore-crash-breaker={value}")]),
                Some(expected),
                "{value}"
            );
        }
    }

    #[tokio::test]
    async fn max_hosting_storage_explicit_value_round_trips() {
        let temp_dir = tempfile::tempdir().unwrap();
        // 2 GiB is deliberately ABOVE the auto-derived clamp ceiling (1 GiB), so
        // an explicit operator value can never coincide with the RAM-scaled
        // default and is therefore always persisted / honored across restarts —
        // regardless of the CI host's real RAM (a 2 GiB runner's derived default
        // is 256 MiB, which a 256 MiB test value would collide with once
        // `skip_serializing_if` drops the auto-derived value; #4565 fix).
        let custom = 2 * 1024 * 1024 * 1024_u64;
        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            max_hosting_storage: Some(custom),
            ..Default::default()
        };
        let cfg = args.build().await.unwrap();
        assert_eq!(cfg.max_hosting_storage, custom);

        // An explicit override is persisted (NOT skipped) and round-trips.
        let serialized = toml::to_string(&cfg).unwrap();
        assert!(
            serialized.contains("max-hosting-storage"),
            "an explicit operator value must be persisted, got:\n{serialized}"
        );
        let deserialized: Config = toml::from_str(&serialized).unwrap();
        assert_eq!(deserialized.max_hosting_storage, custom);
    }

    /// First-boot-pinning fix (#4565): a node that first-boots with the
    /// auto-derived (RAM-scaled) budget must NOT bake it into `config.toml`, so a
    /// later boot re-derives from live RAM. Concretely: (1) the auto-derived
    /// value is omitted from the serialized config, and (2) a `config.toml`
    /// without the key rebuilds to the live-RAM default rather than a pinned
    /// value. Combined with the RAM-scaling proof in `cache.rs`
    /// (`budget_for_ram_scales_and_clamps`), this means a node that first-boots on
    /// a large box and restarts on a smaller box / tighter cgroup gets the
    /// SMALLER budget, not the pinned old one.
    #[tokio::test]
    async fn auto_derived_hosting_budget_is_not_persisted_and_re_derives() {
        let temp_dir = tempfile::tempdir().unwrap();
        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            // No explicit max_hosting_storage -> resolves to the auto-derived
            // RAM-scaled default.
            ..Default::default()
        };
        let cfg = args.build().await.unwrap();
        assert_eq!(
            cfg.max_hosting_storage,
            crate::ring::DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES,
            "with no operator value, the budget must be the auto-derived default"
        );

        // (1) The auto-derived value must be OMITTED from the config.toml the
        // node writes, so nothing is pinned for the next boot to inherit.
        let serialized = std::fs::read_to_string(local_config_toml(temp_dir.path())).unwrap();
        assert!(
            !serialized.contains("max-hosting-storage"),
            "the auto-derived budget must not be pinned into config.toml, got:\n{serialized}"
        );

        // (2) A config.toml WITHOUT the key rebuilds to the live-RAM default
        // (serde `default = default_max_hosting_storage`), i.e. it re-derives
        // rather than reverting to a stale pinned value. On a smaller box the
        // rebuilt value would be smaller; here (same host) it equals the current
        // derived default.
        let rebuilt: Config = toml::from_str(&serialized).unwrap();
        assert_eq!(
            rebuilt.max_hosting_storage,
            crate::ring::default_hosting_budget_bytes(),
            "a config.toml without the key must re-derive the budget from live disk default"
        );
    }

    /// `#6636`: raising `--max-hosting-disk` on an existing node with a persisted
    /// `config.toml` (both default 32 GiB and previously raised 64 GiB -> 100 GiB)
    /// must raise `max_hosting_storage` automatically, while an explicit smaller
    /// `--max-hosting-storage` still persists across restarts.
    #[tokio::test]
    async fn raising_max_hosting_disk_is_not_pinned_by_persisted_config() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let temp_dir = tempfile::tempdir().unwrap();
        let paths = || ConfigPathsArgs {
            config_dir: Some(temp_dir.path().to_path_buf()),
            data_dir: Some(temp_dir.path().to_path_buf()),
            log_dir: Some(temp_dir.path().to_path_buf()),
        };

        // Boot 0: default config writes config.toml without max-hosting-storage.
        let boot0 = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: paths(),
            ..Default::default()
        }
        .build()
        .await
        .unwrap();
        assert_eq!(
            boot0.max_hosting_storage,
            crate::ring::DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES
        );

        // Boot 1: raise --max-hosting-disk to 64 GiB on the existing config.toml.
        let boot1 = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: paths(),
            max_hosting_disk: Some(64 * GIB),
            ..Default::default()
        }
        .build()
        .await
        .unwrap();
        assert_eq!(boot1.max_hosting_disk, 64 * GIB);
        assert_eq!(
            boot1.max_hosting_storage,
            64 * GIB,
            "raising --max-hosting-disk on an existing config.toml must not pin state storage at 32 GiB"
        );

        // Boot 2: raise --max-hosting-disk again to 100 GiB -> must not stay pinned at 64 GiB.
        let boot2 = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: paths(),
            max_hosting_disk: Some(100 * GIB),
            ..Default::default()
        }
        .build()
        .await
        .unwrap();
        assert_eq!(boot2.max_hosting_disk, 100 * GIB);
        assert_eq!(
            boot2.max_hosting_storage,
            100 * GIB,
            "raising --max-hosting-disk a second time must not stay pinned at 64 GiB"
        );

        // Boot 3: explicit smaller --max-hosting-storage (20 GiB) persists on Boot 4.
        let boot3 = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: paths(),
            max_hosting_storage: Some(20 * GIB),
            ..Default::default()
        }
        .build()
        .await
        .unwrap();
        assert_eq!(boot3.max_hosting_storage, 20 * GIB);
        let boot4 = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: paths(),
            ..Default::default()
        }
        .build()
        .await
        .unwrap();
        assert_eq!(boot4.max_hosting_storage, 20 * GIB);
    }
    /// The telemetry endpoint is PERSISTED into config.toml by `build()`, so
    /// changing `DEFAULT_TELEMETRY_ENDPOINT` alone reaches FRESH INSTALLS ONLY —
    /// an existing node merges its stored value back on every start and keeps
    /// the old endpoint forever, even after auto-updating. Same shape as the
    /// hosting-budget sentinel above.
    ///
    /// (a) a stored value equal to the legacy default must RE-DERIVE, and
    /// (b) a genuinely operator-chosen value must SURVIVE.
    #[tokio::test]
    async fn legacy_telemetry_endpoint_re_derives_but_explicit_survives() {
        // (a) upgrade boot with the legacy endpoint persisted.
        let legacy_dir = tempfile::tempdir().unwrap();
        let built = clap_bare_args(legacy_dir.path()).build().await.unwrap();
        let cfg_path = local_config_toml(legacy_dir.path());
        // A released node's file, which held the endpoint (#6675).
        let existing = toml::to_string(&released_file(&built)).unwrap();
        let legacy = existing.replace(DEFAULT_TELEMETRY_ENDPOINT, LEGACY_TELEMETRY_ENDPOINT);
        assert!(
            legacy.contains(LEGACY_TELEMETRY_ENDPOINT),
            "fixture must actually contain the legacy endpoint, got:\n{legacy}"
        );
        std::fs::write(&cfg_path, legacy).unwrap();
        let upgraded = clap_bare_args(legacy_dir.path()).build().await.unwrap();
        assert_eq!(
            upgraded.telemetry.endpoint, DEFAULT_TELEMETRY_ENDPOINT,
            "a persisted LEGACY telemetry endpoint must re-derive on upgrade, \
             otherwise this change reaches fresh installs only"
        );
        let rewritten = std::fs::read_to_string(&cfg_path).unwrap();
        assert!(
            !rewritten.contains("telemetry-endpoint"),
            "the re-derived default must not be written back as a choice (#6675):\n{rewritten}"
        );

        // (b) an operator's own endpoint must not be clobbered by the sentinel.
        let custom_dir = tempfile::tempdir().unwrap();
        let built = clap_bare_args(custom_dir.path()).build().await.unwrap();
        let custom_path = local_config_toml(custom_dir.path());
        let base = toml::to_string(&released_file(&built)).unwrap();
        let chosen = "http://otel.example.invalid:4318";
        std::fs::write(
            &custom_path,
            base.replace(DEFAULT_TELEMETRY_ENDPOINT, chosen),
        )
        .unwrap();
        let kept = clap_bare_args(custom_dir.path()).build().await.unwrap();
        assert_eq!(
            kept.telemetry.endpoint, chosen,
            "an operator-chosen endpoint must survive; only the legacy default re-derives"
        );
    }

    /// #4565 upgrade migration: an existing `config.toml` from a pre-A2 release
    /// pinned the OLD flat 1 GiB default as `max-hosting-storage = 1073741824`.
    /// `skip_serializing_if` alone only stops NEW configs from pinning, so on
    /// upgrade that historical value must be treated as auto-derived and
    /// re-derived from live RAM — otherwise a small box that upgraded keeps the
    /// 1 GiB budget and stays on the #4565 OOM path.
    ///
    /// `default_hosting_budget_bytes()` reads the test host's real RAM, so on a
    /// >= 8 GiB host the re-derived value coincidentally equals 1 GiB. The
    /// control case (b) — an explicit non-legacy value must survive — is what
    /// makes this test meaningful regardless of host RAM; on a small /
    /// cgroup-limited host, case (a) additionally fails without the migration.
    #[tokio::test]
    async fn legacy_pinned_hosting_budget_re_derives_but_explicit_survives() {
        // (a) A legacy config.toml pinning the exact 1 GiB sentinel. Generate a
        // valid config first (the auto value is skip-serialized), then inject the
        // historical line to mimic the pre-A2 on-disk state, then rebuild as an
        // "upgrade boot".
        let legacy_dir = tempfile::tempdir().unwrap();
        clap_bare_args(legacy_dir.path()).build().await.unwrap();
        let cfg_path = local_config_toml(legacy_dir.path());
        let existing = std::fs::read_to_string(&cfg_path).unwrap();
        assert!(
            !existing.contains("max-hosting-storage"),
            "fresh build must not persist the auto-derived value, got:\n{existing}"
        );
        // Top-level key prepended before any table header (valid TOML).
        std::fs::write(
            &cfg_path,
            format!("max-hosting-storage = 1073741824\n{existing}"),
        )
        .unwrap();
        let upgraded = clap_bare_args(legacy_dir.path()).build().await.unwrap();
        assert_eq!(
            upgraded.max_hosting_storage,
            crate::ring::DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES,
            "a legacy auto-persisted 1 GiB default must re-derive from live RAM \
             on upgrade, not stay pinned"
        );

        // (b) Control: an explicit NON-legacy persisted value (2 GiB, above the
        // auto ceiling) is a real operator choice and MUST survive the upgrade.
        // This proves the migration is value-specific (targets only the old
        // default sentinel), not a blanket re-derivation — meaningful on any RAM.
        let explicit_dir = tempfile::tempdir().unwrap();
        clap_bare_args(explicit_dir.path()).build().await.unwrap();
        let cfg_path = local_config_toml(explicit_dir.path());
        let existing = std::fs::read_to_string(&cfg_path).unwrap();
        std::fs::write(
            &cfg_path,
            format!("max-hosting-storage = 2147483648\n{existing}"),
        )
        .unwrap();
        let upgraded = clap_bare_args(explicit_dir.path()).build().await.unwrap();
        assert_eq!(
            upgraded.max_hosting_storage,
            2 * 1024 * 1024 * 1024_u64,
            "an explicit non-legacy persisted value must survive upgrade"
        );
    }

    /// Desktop peers default to a 5 GiB aggregate disk cap, gateways and hosted
    /// servers keep 32 GiB. Every release through 0.2.174 wrote
    /// `max-hosting-disk = 34359738368` into every `config.toml`, so a desktop
    /// peer upgrading from one must read it as unset, or the new default would
    /// only reach fresh installs. From `PRESENCE_CONFIG_FORMAT` on the key is
    /// written only when chosen, so a chosen 32 GiB (or any value) survives,
    /// and a rollback to a release that rewrites the old default migrates
    /// again on the way back. Runs `build()` twice per case, as a restart
    /// does, the second build reading the file the test wrote.
    #[tokio::test]
    async fn max_hosting_disk_default_is_per_profile_and_upgrades_from_the_old_default() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let desktop_default = crate::ring::DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES;
        let server_default = crate::ring::DEFAULT_MAX_HOSTING_DISK_BYTES;
        let old_default = crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES;
        assert_eq!(desktop_default, 5 * GIB);
        assert_eq!(server_default, 32 * GIB);
        assert_eq!(old_default, 32 * GIB);
        let legacy_format = PRESENCE_CONFIG_FORMAT - 1;

        fn gateway(args: &mut ConfigArgs) {
            args.network_api.is_gateway = true;
            args.network_api.public_address = Some("1.2.3.4".parse().unwrap());
            args.network_api.public_port = Some(31337);
            args.network_api.location = Some(0.5);
        }

        struct Restart {
            /// `max-hosting-disk` in the file; `None` leaves the key out.
            persisted: Option<u64>,
            /// The file's `config-format`; `None` leaves the key out, as every
            /// release before #6681 (and a rollback rewrite) does.
            format: Option<u32>,
            written_as_gateway: bool,
            now_gateway: bool,
            cli: Option<u64>,
            /// `max-hosting-storage` in the file; `None` leaves the key out.
            storage: Option<u64>,
            /// Whether the first build ran in hosted mode (so the file says
            /// `hosted-mode = true`), and the second build's `--hosted-mode`.
            written_hosted: bool,
            now_hosted: Option<bool>,
        }

        /// Write a `config.toml` shaped like the given format's (see below),
        /// then rebuild. Returns the rebuilt `(max_hosting_disk,
        /// max_hosting_storage)`, the file the rebuild wrote, and the
        /// old-default note the rebuild logs, if any.
        async fn restart_noted(r: Restart) -> (u64, u64, String, Option<String>) {
            let dir = tempfile::tempdir().unwrap();
            let mut first = clap_bare_args(dir.path());
            if r.written_as_gateway {
                gateway(&mut first);
            }
            if r.written_hosted {
                first.ws_api.hosted_mode = Some(true);
            }
            let base = first.build().await.unwrap();
            // A file below `PRESENCE_CONFIG_FORMAT` holds every setting, minus
            // `max-hosting-storage`, which those releases left out at its
            // 32 GiB default. A later file holds what the node wrote: only
            // choices and required settings.
            let mut table = if matches!(r.format, Some(f) if f >= PRESENCE_CONFIG_FORMAT) {
                let written = std::fs::read_to_string(local_config_toml(dir.path())).unwrap();
                toml::from_str::<toml::Table>(&written).unwrap()
            } else {
                let mut full = toml::Table::try_from(&base).unwrap();
                full.remove("max-hosting-storage");
                full
            };
            match r.persisted {
                Some(v) => {
                    table.insert(
                        "max-hosting-disk".into(),
                        toml::Value::Integer(i64::try_from(v).unwrap()),
                    );
                }
                None => {
                    table.remove("max-hosting-disk");
                }
            }
            if let Some(v) = r.storage {
                table.insert(
                    "max-hosting-storage".into(),
                    toml::Value::Integer(i64::try_from(v).unwrap()),
                );
            }
            match r.format {
                Some(f) => {
                    table.insert(CONFIG_FORMAT_KEY.into(), toml::Value::Integer(i64::from(f)));
                }
                None => {
                    table.remove(CONFIG_FORMAT_KEY);
                }
            }
            std::fs::write(
                local_config_toml(dir.path()),
                toml::to_string(&table).unwrap(),
            )
            .unwrap();
            let mut second = clap_bare_args(dir.path());
            if r.now_gateway {
                gateway(&mut second);
            }
            second.ws_api.hosted_mode = r.now_hosted;
            second.max_hosting_disk = r.cli;
            let cfg = second.build().await.unwrap();
            let written = std::fs::read_to_string(local_config_toml(dir.path())).unwrap();
            // The note is logged by the replay after the logger exists, as
            // the binary does, never by build() itself.
            let (logs, guard) = crate::util::test_log_capture::install();
            cfg.log_config_file_notes();
            drop(guard);
            let note = logs
                .lock()
                .unwrap()
                .iter()
                .find(|l| l.starts_with("INFO") && l.contains("max-hosting-disk = 34359738368"))
                .cloned();
            assert_eq!(note.is_some(), cfg.hosting_disk_legacy_default);
            // A third boot reads back what the second wrote and must land
            // on the same caps and the same file: nothing re-derives.
            let mut third = clap_bare_args(dir.path());
            if r.now_gateway {
                gateway(&mut third);
            }
            third.ws_api.hosted_mode = r.now_hosted;
            third.max_hosting_disk = r.cli;
            let again = third.build().await.unwrap();
            assert_eq!(
                (again.max_hosting_disk, again.max_hosting_storage),
                (cfg.max_hosting_disk, cfg.max_hosting_storage),
                "a third boot must keep the caps the second resolved"
            );
            assert_eq!(
                std::fs::read_to_string(local_config_toml(dir.path())).unwrap(),
                written,
                "a third boot must write the same file"
            );
            (cfg.max_hosting_disk, cfg.max_hosting_storage, written, note)
        }
        async fn restart(r: Restart) -> (u64, u64, String) {
            let (disk, storage, written, _) = restart_noted(r).await;
            (disk, storage, written)
        }
        let r = |persisted, format, written_as_gateway, now_gateway| Restart {
            persisted,
            format,
            written_as_gateway,
            now_gateway,
            cli: None,
            storage: None,
            written_hosted: false,
            now_hosted: None,
        };
        let writes_disk = |written: &str| {
            written
                .lines()
                .any(|l| l.trim_start().starts_with("max-hosting-disk"))
        };

        // Fresh installs: the per-profile default, written nowhere.
        let (disk, storage, written) = restart(r(None, Some(CONFIG_FORMAT), false, false)).await;
        assert_eq!(disk, desktop_default, "fresh desktop peer");
        assert_eq!(storage, desktop_default, "state cap follows the disk cap");
        assert!(
            !writes_disk(&written) && !written.contains("max-hosting-storage"),
            "a default is not a choice and must not be written, got:\n{written}"
        );
        let (disk, storage, written) = restart(r(None, Some(CONFIG_FORMAT), true, true)).await;
        assert_eq!(disk, server_default, "fresh gateway keeps 32 GiB");
        assert_eq!(storage, server_default);
        assert!(!writes_disk(&written), "got:\n{written}");

        // The upgrade: a desktop peer whose released file carries the old
        // 32 GiB, with and without a `config-format` key.
        for format in [None, Some(legacy_format)] {
            let (disk, storage, written, noted) =
                restart_noted(r(Some(old_default), format, false, false)).await;
            let note =
                noted.unwrap_or_else(|| panic!("the migration must be noted (format {format:?})"));
            for needle in [
                "config.toml",
                "34359738368",
                &crate::ring::DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES.to_string(),
                "--max-hosting-disk",
                "MAX_HOSTING_DISK",
            ] {
                assert!(
                    note.contains(needle),
                    "`{needle}` in {note:?} (format {format:?})"
                );
            }
            assert_eq!(
                disk, desktop_default,
                "an upgrading desktop peer (format {format:?}) must adopt 5 GiB"
            );
            assert_eq!(storage, desktop_default);
            assert!(
                !writes_disk(&written),
                "the migrated default must not be written back as a choice, got:\n{written}"
            );
        }
        // A gateway with the same file keeps 32 GiB, its default anyway.
        let (disk, _, written, noted) = restart_noted(r(Some(old_default), None, true, true)).await;
        assert_eq!(disk, server_default, "an upgrading gateway keeps 32 GiB");
        assert!(!writes_disk(&written), "got:\n{written}");
        assert!(
            noted.is_none(),
            "nothing changed for a gateway, so nothing is noted"
        );
        // A desktop operator who chose 5 GiB on a release that wrote every
        // key: it is a choice there (those releases wrote only 32 GiB as the
        // default), so it is written back and survives a rollback.
        for format in [None, Some(legacy_format)] {
            let (disk, _, written, noted) =
                restart_noted(r(Some(desktop_default), format, false, false)).await;
            assert_eq!(disk, desktop_default);
            assert!(
                writes_disk(&written),
                "a 5 GiB chosen in a legacy file must be written back (format \
                 {format:?}), or a rollback would run 32 GiB, got:\n{written}"
            );
            assert!(noted.is_none());
        }
        // An explicit state cap above the desktop default raises an unset disk
        // cap to fit it instead of being cut to 5 GiB, in either format and
        // whether or not the legacy file carried the old disk default.
        for (persisted, format) in [
            (None, Some(CONFIG_FORMAT)),
            (Some(old_default), None),
            (None, None),
        ] {
            let (disk, storage, written, noted) = restart_noted(Restart {
                storage: Some(20 * GIB),
                ..r(persisted, format, false, false)
            })
            .await;
            assert_eq!(
                storage,
                20 * GIB,
                "an explicit 20 GiB state cap must survive ({persisted:?}, {format:?})"
            );
            assert_eq!(
                disk, old_default,
                "an explicit state cap keeps the 32 GiB disk cap it ran under \
                 before ({persisted:?}, {format:?})"
            );
            assert!(
                written.contains("max-hosting-disk"),
                "the raised disk cap is written, so dropping the state cap later \
                 keeps it ({persisted:?}, {format:?}):\n{written}"
            );
            assert!(
                noted.is_none(),
                "the cap stayed at 32 GiB, so there is nothing to note \
                 ({persisted:?}, {format:?})"
            );
        }
        // A legacy desktop file with the stale 32 GiB disk key and a chosen
        // state cap under the desktop default: the stale key migrates, the
        // state cap is kept, and the drop is noted.
        let (disk, storage, _, noted) = restart_noted(Restart {
            storage: Some(2 * GIB),
            ..r(Some(old_default), None, false, false)
        })
        .await;
        assert_eq!((disk, storage), (desktop_default, 2 * GIB));
        assert!(
            noted.is_some(),
            "the disk cap fell from 32 GiB, so it is noted"
        );
        // A state cap below the desktop default leaves the disk cap alone.
        let (disk, storage, _) = restart(Restart {
            storage: Some(2 * GIB),
            ..r(None, Some(CONFIG_FORMAT), false, false)
        })
        .await;
        assert_eq!((disk, storage), (desktop_default, 2 * GIB));
        // The raise stops at the 32 GiB every profile had before, so a state
        // cap above it is bounded exactly as on earlier releases, on a desktop
        // peer and on a gateway alike.
        for gw in [false, true] {
            let (disk, _, _) = restart(Restart {
                storage: Some(100 * GIB),
                ..r(None, Some(CONFIG_FORMAT), gw, gw)
            })
            .await;
            assert_eq!(disk, old_default, "gateway={gw}: raise bounded at 32 GiB");
        }
        // An explicit 32 GiB state cap on a desktop peer. Releases wrote
        // `max-hosting-storage` at 32 GiB only when chosen, so it is a choice and raises
        // the disk cap, in a format-3 file and beside a legacy file's old
        // disk default alike.
        for (persisted, format) in [(None, Some(CONFIG_FORMAT)), (Some(old_default), None)] {
            let (disk, storage, _) = restart(Restart {
                storage: Some(old_default),
                ..r(persisted, format, false, false)
            })
            .await;
            assert_eq!(
                (disk, storage),
                (old_default, old_default),
                "an explicit 32 GiB state cap on a desktop peer ({persisted:?}, {format:?})"
            );
        }
        // Hosted-mode servers keep 32 GiB, by flag or from the file, and a
        // legacy hosted file's 32 GiB is not migrated or noted.
        for (written_hosted, now_hosted, persisted, format) in [
            (true, Some(true), Some(old_default), None),
            (true, None, Some(old_default), None),
            (true, None, None, Some(CONFIG_FORMAT)),
            (false, Some(true), None, Some(CONFIG_FORMAT)),
        ] {
            let (disk, _, written, noted) = restart_noted(Restart {
                written_hosted,
                now_hosted,
                ..r(persisted, format, false, false)
            })
            .await;
            assert_eq!(
                disk, server_default,
                "hosted ({written_hosted}, {now_hosted:?}, {format:?}) keeps 32 GiB"
            );
            assert!(noted.is_none());
            assert!(!writes_disk(&written), "got:\n{written}");
        }
        // A legacy desktop file on a node promoted to gateway: 32 GiB.
        let (disk, _, _) = restart(r(Some(old_default), None, false, true)).await;
        assert_eq!(disk, server_default);

        // Explicit values survive, on either profile, in either format.
        for format in [None, Some(CONFIG_FORMAT)] {
            let (disk, storage, written) = restart(r(Some(20 * GIB), format, false, false)).await;
            assert_eq!(disk, 20 * GIB, "an explicit desktop value must survive");
            assert_eq!(storage, 20 * GIB);
            assert!(
                writes_disk(&written),
                "a choice is written, got:\n{written}"
            );
            let (disk, _, _) = restart(r(Some(2 * GIB), format, true, true)).await;
            assert_eq!(disk, 2 * GIB, "an explicit gateway value must survive");
        }
        // The review's blocking case: a desktop operator who chose the old
        // 32 GiB on this release keeps it across restarts.
        let (disk, _, written) =
            restart(r(Some(old_default), Some(CONFIG_FORMAT), false, false)).await;
        assert_eq!(
            disk, old_default,
            "a 32 GiB chosen in a format-3 file is a choice, not the old default"
        );
        assert!(
            writes_disk(&written),
            "and it is written back, got:\n{written}"
        );

        // A CLI value wins over the file, including over the old default.
        let (disk, _, _, noted) = restart_noted(Restart {
            cli: Some(40 * GIB),
            ..r(Some(old_default), None, false, false)
        })
        .await;
        assert_eq!(disk, 40 * GIB, "a CLI value must win");
        assert!(
            noted.is_none(),
            "the old default did not apply, so nothing is noted"
        );

        // A persisted `is-gateway = true` keeps the node a gateway even without
        // the flag, so it keeps the server default.
        let (disk, _, _) = restart(r(Some(server_default), None, true, false)).await;
        assert_eq!(disk, server_default);
    }

    /// An explicit `max-hosting-storage` survives a flagless restart on either
    /// profile, including one equal to the desktop disk default (5 GiB) under
    /// a larger disk cap: the value is only a default when it equals the
    /// node's own `max-hosting-disk`.
    #[tokio::test]
    async fn an_explicit_max_hosting_storage_equal_to_the_desktop_default_survives() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let five = crate::ring::DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES;
        for is_gateway in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut first = clap_bare_args(dir.path());
            if is_gateway {
                first.network_api.is_gateway = true;
                first.network_api.public_address = Some("1.2.3.4".parse().unwrap());
                first.network_api.public_port = Some(31337);
                first.network_api.location = Some(0.5);
            } else {
                first.max_hosting_disk = Some(20 * GIB);
            }
            first.max_hosting_storage = Some(five);
            let built = first.build().await.unwrap();
            assert_eq!(built.max_hosting_storage, five);
            let mut second = clap_bare_args(dir.path());
            if is_gateway {
                second.network_api.is_gateway = true;
                second.network_api.public_address = Some("1.2.3.4".parse().unwrap());
                second.network_api.public_port = Some(31337);
                second.network_api.location = Some(0.5);
            }
            let rebuilt = second.build().await.unwrap();
            assert_eq!(
                rebuilt.max_hosting_storage, five,
                "gateway={is_gateway}: an explicit 5 GiB state cap must survive a restart"
            );
        }
    }

    /// A chosen 32 GiB `max-hosting-storage` under a different disk cap is
    /// written by the real file writer and survives a flagless restart. The
    /// field used to be skipped at exactly 32 GiB when serialized, so the
    /// choice was lost and the state cap followed the disk cap.
    #[tokio::test]
    async fn a_chosen_32_gib_state_cap_is_written_and_survives_a_restart() {
        const GIB: u64 = 1024 * 1024 * 1024;
        #[derive(Clone, Copy, Debug)]
        enum Role {
            Desktop,
            Gateway,
            Hosted,
        }
        fn args(dir: &std::path::Path, role: Role) -> ConfigArgs {
            let mut a = clap_bare_args(dir);
            match role {
                Role::Desktop => {}
                Role::Gateway => {
                    a.network_api.is_gateway = true;
                    a.network_api.public_address = Some("1.2.3.4".parse().unwrap());
                    a.network_api.public_port = Some(31337);
                    a.network_api.location = Some(0.5);
                }
                Role::Hosted => a.ws_api.hosted_mode = Some(true),
            }
            a
        }
        for role in [Role::Desktop, Role::Gateway, Role::Hosted] {
            let dir = tempfile::tempdir().unwrap();
            let mut first = args(dir.path(), role);
            first.max_hosting_storage = Some(32 * GIB);
            first.max_hosting_disk = Some(64 * GIB);
            let built = first.build().await.unwrap();
            assert_eq!(
                (built.max_hosting_disk, built.max_hosting_storage),
                (64 * GIB, 32 * GIB),
                "{role:?}"
            );
            let written = std::fs::read_to_string(local_config_toml(dir.path())).unwrap();
            assert!(
                written.contains("max-hosting-storage"),
                "{role:?}: a chosen state cap must be written:\n{written}"
            );
            let rebuilt = args(dir.path(), role).build().await.unwrap();
            assert_eq!(
                (rebuilt.max_hosting_disk, rebuilt.max_hosting_storage),
                (64 * GIB, 32 * GIB),
                "{role:?}: a chosen 32 GiB state cap must survive a flagless restart"
            );
        }
    }

    /// A gateway's 32 GiB state cap is kept when the file sets the key without
    /// a disk key and the disk cap comes from the CLI, and when a legacy file
    /// (no `config-format`) holds it under a larger disk cap. A missing disk
    /// key deserializes to 32 GiB, which made the first read as "equal to the
    /// disk cap", and the second was read as a server default.
    #[tokio::test]
    async fn a_gateway_keeps_a_32_gib_state_cap_from_a_trimmed_or_legacy_file() {
        const GIB: u64 = 1024 * 1024 * 1024;
        fn gateway(dir: &std::path::Path) -> ConfigArgs {
            let mut a = clap_bare_args(dir);
            a.network_api.is_gateway = true;
            a.network_api.public_address = Some("1.2.3.4".parse().unwrap());
            a.network_api.public_port = Some(31337);
            a.network_api.location = Some(0.5);
            a
        }
        // Format 3, the file sets only the state cap, the disk cap is a flag.
        let dir = tempfile::tempdir().unwrap();
        gateway(dir.path()).build().await.unwrap();
        let path = local_config_toml(dir.path());
        let mut table: toml::Table = std::fs::read_to_string(&path).unwrap().parse().unwrap();
        assert!(!table.contains_key("max-hosting-disk"));
        table.insert(
            "max-hosting-storage".into(),
            toml::Value::Integer((32 * GIB) as i64),
        );
        std::fs::write(&path, toml::to_string(&table).unwrap()).unwrap();
        let mut second = gateway(dir.path());
        second.max_hosting_disk = Some(64 * GIB);
        let rebuilt = second.build().await.unwrap();
        assert_eq!(
            (rebuilt.max_hosting_disk, rebuilt.max_hosting_storage),
            (64 * GIB, 32 * GIB),
            "format 3: a state cap the file sets is a choice"
        );

        // Legacy: no config-format, storage 32 GiB under a 64 GiB disk cap.
        let dir = tempfile::tempdir().unwrap();
        gateway(dir.path()).build().await.unwrap();
        let path = local_config_toml(dir.path());
        let mut table: toml::Table = std::fs::read_to_string(&path).unwrap().parse().unwrap();
        table.remove(CONFIG_FORMAT_KEY);
        table.insert(
            "max-hosting-storage".into(),
            toml::Value::Integer((32 * GIB) as i64),
        );
        table.insert(
            "max-hosting-disk".into(),
            toml::Value::Integer((64 * GIB) as i64),
        );
        std::fs::write(&path, toml::to_string(&table).unwrap()).unwrap();
        let rebuilt = gateway(dir.path()).build().await.unwrap();
        assert_eq!(
            (rebuilt.max_hosting_disk, rebuilt.max_hosting_storage),
            (64 * GIB, 32 * GIB),
            "legacy: 32 GiB under a larger disk cap was chosen"
        );
    }

    #[tokio::test]
    async fn module_cache_budget_defaults_to_ram_scaled_clamped() {
        let min = crate::wasm_runtime::MIN_DEFAULT_MODULE_CACHE_BUDGET_BYTES;
        let max = crate::wasm_runtime::MAX_DEFAULT_MODULE_CACHE_BUDGET_BYTES;

        // Default non-gateway, non-hosted peer uses the Desktop memory profile.
        let desktop_dir = tempfile::tempdir().unwrap();
        let desktop_args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(desktop_dir.path().to_path_buf()),
                data_dir: Some(desktop_dir.path().to_path_buf()),
                log_dir: Some(desktop_dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        let desktop_cfg = desktop_args.build().await.unwrap();
        assert_eq!(desktop_cfg.memory_profile(), MemoryProfile::Desktop);
        assert_eq!(
            desktop_cfg.module_cache_budget_bytes,
            crate::wasm_runtime::default_module_cache_budget_bytes_for_profile(
                MemoryProfile::Desktop
            ),
            "desktop default module cache budget should resolve through the Desktop profile"
        );
        assert!(
            (min..=max).contains(&desktop_cfg.module_cache_budget_bytes),
            "desktop budget {} must be within the [{min}, {max}] clamp",
            desktop_cfg.module_cache_budget_bytes
        );

        // Gateways and hosted-mode nodes use the Server memory profile (full RAM scaling).
        let gw_dir = tempfile::tempdir().unwrap();
        let mut gw_args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(gw_dir.path().to_path_buf()),
                data_dir: Some(gw_dir.path().to_path_buf()),
                log_dir: Some(gw_dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        gw_args.network_api.is_gateway = true;
        gw_args.network_api.public_address = Some("1.2.3.4".parse().unwrap());
        gw_args.network_api.public_port = Some(31337);
        gw_args.network_api.location = Some(0.5);
        let gw_cfg = gw_args.build().await.unwrap();
        assert_eq!(gw_cfg.memory_profile(), MemoryProfile::Server);
        assert_eq!(
            gw_cfg.module_cache_budget_bytes,
            crate::wasm_runtime::default_module_cache_budget_bytes(),
            "gateway default module cache budget should use full RAM scaling"
        );

        let hosted_dir = tempfile::tempdir().unwrap();
        let mut hosted_args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(hosted_dir.path().to_path_buf()),
                data_dir: Some(hosted_dir.path().to_path_buf()),
                log_dir: Some(hosted_dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        hosted_args.ws_api.hosted_mode = Some(true);
        let hosted_cfg = hosted_args.build().await.unwrap();
        assert_eq!(hosted_cfg.memory_profile(), MemoryProfile::Server);
        assert_eq!(
            hosted_cfg.module_cache_budget_bytes,
            crate::wasm_runtime::default_module_cache_budget_bytes(),
            "hosted-mode default module cache budget should use full RAM scaling"
        );
    }

    #[tokio::test]
    async fn module_cache_budget_explicit_value_round_trips() {
        let temp_dir = tempfile::tempdir().unwrap();
        let custom = 768 * 1024 * 1024_usize;
        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            module_cache_budget_bytes: Some(custom),
            ..Default::default()
        };
        let cfg = args.build().await.unwrap();
        assert_eq!(cfg.module_cache_budget_bytes, custom);

        // Round-trips through TOML serialization.
        let serialized = toml::to_string(&cfg).unwrap();
        assert!(serialized.contains("module-cache-budget-bytes"));
        let deserialized: Config = toml::from_str(&serialized).unwrap();
        assert_eq!(deserialized.module_cache_budget_bytes, custom);
    }

    /// Build a minimal local-mode ConfigArgs with the given CIDR list and
    /// return the result of `build().await`. The allowed_source_cidrs path
    /// is the only interesting variation; everything else is defaulted.
    async fn build_with_cidrs(cidrs: Option<Vec<String>>) -> anyhow::Result<Config> {
        let temp_dir = tempfile::tempdir().unwrap();
        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            ws_api: WebsocketApiArgs {
                allowed_source_cidrs: cidrs,
                ..Default::default()
            },
            ..Default::default()
        };
        args.build().await
    }

    #[tokio::test]
    async fn allowed_source_cidrs_round_trip_through_build() {
        let cfg = build_with_cidrs(Some(vec![
            "100.64.0.0/10".to_string(),
            "fd7a:115c:a1e0::/48".to_string(),
        ]))
        .await
        .unwrap();
        assert_eq!(cfg.ws_api.allowed_source_cidrs.len(), 2);
        assert_eq!(
            cfg.ws_api.allowed_source_cidrs[0],
            "100.64.0.0/10".parse::<ipnet::IpNet>().unwrap()
        );
        assert_eq!(
            cfg.ws_api.allowed_source_cidrs[1],
            "fd7a:115c:a1e0::/48".parse::<ipnet::IpNet>().unwrap()
        );
    }

    #[tokio::test]
    async fn allowed_source_cidrs_default_is_empty() {
        // Regression guard: if the user configures nothing, the built
        // config must carry an empty vec so the server-side filter falls
        // back to private-only behavior.
        let cfg = build_with_cidrs(None).await.unwrap();
        assert!(cfg.ws_api.allowed_source_cidrs.is_empty());
    }

    #[tokio::test]
    async fn allowed_source_cidrs_rejects_malformed() {
        let err = build_with_cidrs(Some(vec!["not-a-cidr".to_string()]))
            .await
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("allowed-source-cidrs") && msg.contains("not-a-cidr"),
            "error should name the field and the offending value: {msg}"
        );
    }

    #[tokio::test]
    async fn allowed_source_cidrs_rejects_whole_internet_catchall() {
        // 0.0.0.0/0 parses fine as IpNet but the validator must reject
        // it — this is the footgun the middleware can't defend against
        // once the vec is populated.
        let err = build_with_cidrs(Some(vec!["0.0.0.0/0".to_string()]))
            .await
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("0.0.0.0/0") && msg.contains("/8"),
            "error should explain why and name the minimum: {msg}"
        );
    }

    #[tokio::test]
    async fn allowed_source_cidrs_rejects_ipv6_catchall() {
        let err = build_with_cidrs(Some(vec!["::/0".to_string()]))
            .await
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("::/0") && msg.contains("/16"));
    }

    /// Write a config.toml to `dir` by serializing a default local-mode
    /// Config and patching ws-api fields into it.
    async fn write_config_toml_with_ws_api(dir: &Path, ws_api_patch: &WebsocketApiConfig) {
        // Build a valid base config we can serialize
        let base_args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(dir.to_path_buf()),
                data_dir: Some(dir.to_path_buf()),
                log_dir: Some(dir.to_path_buf()),
            },
            ..Default::default()
        };
        let mut base_cfg = base_args.build().await.unwrap();
        base_cfg.ws_api = ws_api_patch.clone();
        let toml_str = toml::to_string(&base_cfg).unwrap();
        std::fs::write(base_cfg.config_file_dir().join("config.toml"), toml_str).unwrap();
    }

    #[tokio::test]
    async fn file_config_cidrs_merged_into_build() {
        // Regression test: allowed-source-cidrs and allowed-host set in
        // config.toml were silently dropped because the merge block in
        // build() didn't copy them from the file config into ConfigArgs.
        let temp_dir = tempfile::tempdir().unwrap();
        write_config_toml_with_ws_api(
            temp_dir.path(),
            &WebsocketApiConfig {
                allowed_source_cidrs: vec![
                    "100.64.0.0/10".parse().unwrap(),
                    "fd7a:115c:a1e0::/48".parse().unwrap(),
                ],
                allowed_hosts: vec!["my-tailscale-host".to_string()],
                ..Default::default()
            },
        )
        .await;

        // Build again from the config file (no CLI overrides for these fields)
        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        let cfg = args.build().await.unwrap();

        assert_eq!(
            cfg.ws_api.allowed_source_cidrs.len(),
            2,
            "CIDRs from config.toml must be present in built config"
        );
        assert_eq!(
            cfg.ws_api.allowed_source_cidrs[0],
            "100.64.0.0/10".parse::<ipnet::IpNet>().unwrap()
        );
        assert_eq!(
            cfg.ws_api.allowed_source_cidrs[1],
            "fd7a:115c:a1e0::/48".parse::<ipnet::IpNet>().unwrap()
        );
        assert_eq!(
            cfg.ws_api.allowed_hosts,
            vec!["my-tailscale-host".to_string()],
            "allowed-host from config.toml must be present in built config"
        );
    }

    /// A local-mode `ConfigArgs` pointing every path at `dir`. Used to seed a
    /// `config.toml` (first `build()` persists it) and to read it back on a
    /// later bare build — the real persistence round-trip.
    fn local_args(dir: &Path) -> ConfigArgs {
        ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(dir.to_path_buf()),
                data_dir: Some(dir.to_path_buf()),
                log_dir: Some(dir.to_path_buf()),
            },
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn gateway_role_and_total_bandwidth_round_trip_through_build() {
        // Regression for #4275: is_gateway/location/total_bandwidth_limit are
        // written to config.toml but build()'s merge never read them back, so a
        // bare `freenet network` demoted the gateway and dropped its bandwidth
        // cap. Exercises the real round-trip: first build persists, bare build
        // reads back.
        let temp_dir = tempfile::tempdir().unwrap();

        let mut first = local_args(temp_dir.path());
        first.network_api.is_gateway = true;
        first.network_api.public_address = Some("1.2.3.4".parse().unwrap());
        first.network_api.public_port = Some(31337);
        first.network_api.location = Some(0.5);
        first.network_api.total_bandwidth_limit = Some(100_000_000);
        first.network_api.max_connections = Some(2000);
        first.build().await.unwrap();
        assert!(
            local_config_toml(temp_dir.path()).exists(),
            "first build with flags must persist config.toml"
        );

        let cfg = local_args(temp_dir.path()).build().await.unwrap();

        assert!(
            cfg.is_gateway,
            "is_gateway from config.toml must survive a bare build (node must stay a gateway)"
        );
        assert_eq!(
            cfg.location,
            Some(0.5),
            "location from config.toml must survive a bare build"
        );
        assert_eq!(
            cfg.network_api.total_bandwidth_limit,
            Some(100_000_000),
            "total_bandwidth_limit from config.toml must survive a bare build"
        );
        assert_eq!(
            cfg.network_api.max_connections, 2000,
            "max_connections from config.toml must survive a bare build"
        );
        assert!(
            cfg.peer_id.is_some(),
            "peer_id must be reconstructed from the restored public address/port"
        );
    }

    #[tokio::test]
    async fn gateway_in_config_without_public_address_fails_validation() {
        // A config.toml claiming is_gateway=true with no public address must be
        // rejected, not silently armed — which only holds if validate() runs
        // after the merge. The normal flow can't produce such a file (validate
        // rejects it up front), so hand-craft it: seed a valid non-gateway
        // config.toml, then flip is_gateway on with no public address.
        let temp_dir = tempfile::tempdir().unwrap();
        let mut seeded = local_args(temp_dir.path()).build().await.unwrap();
        seeded.is_gateway = true;
        seeded.network_api.public_address = None;
        seeded.network_api.public_port = None;
        std::fs::write(
            local_config_toml(temp_dir.path()),
            toml::to_string(&seeded).unwrap(),
        )
        .unwrap();

        let err = local_args(temp_dir.path()).build().await.unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("public network address"),
            "an is_gateway=true config without a public address must fail validation: {msg}"
        );
    }

    /// `transport-quic` survives a bare restart through `build()`'s merge,
    /// including an explicit "off" (an operator's opt-out must outlive a
    /// later change of the default) and a value this binary does not know (a
    /// rollback must keep a later release's setting), and a value on the
    /// command line wins over the file.
    #[tokio::test]
    async fn transport_quic_survives_a_bare_build_and_cli_overrides_it() {
        for value in ["shadow", "prefer", "off", "a-later-mode"] {
            let temp_dir = tempfile::tempdir().unwrap();
            let mut first = local_args(temp_dir.path());
            first.network_api.transport_quic = Some(value.to_string());
            first.build().await.unwrap();

            let cfg = local_args(temp_dir.path()).build().await.unwrap();
            assert_eq!(
                cfg.network_api.transport_quic.as_deref(),
                Some(value),
                "transport-quic = {value:?} must survive a bare build"
            );

            let other = if value == "prefer" { "off" } else { "prefer" };
            let mut cli = local_args(temp_dir.path());
            cli.network_api.transport_quic = Some(other.to_string());
            let cfg = cli.build().await.unwrap();
            assert_eq!(
                cfg.network_api.transport_quic.as_deref(),
                Some(other),
                "the command line overrides the file"
            );
            assert_eq!(cfg.network_api.quic_settings().is_some(), other == "prefer");
        }
    }

    /// `quic-data-percent` (#5940) survives a bare restart as written, and only
    /// a whole number from 0 to 100 reads as a share: anything else reads as
    /// unset, so the release's share applies.
    #[tokio::test]
    async fn quic_data_percent_survives_a_bare_build_and_unknown_values_read_as_unset() {
        let temp_dir = tempfile::tempdir().unwrap();
        let cfg = local_args(temp_dir.path()).build().await.unwrap();
        assert_eq!(cfg.network_api.quic_data_percent, None);
        assert_eq!(cfg.network_api.quic_data_percent(), None);

        for (value, percent) in [
            ("0", Some(0)),
            ("5", Some(5)),
            (" 25 ", Some(25)),
            ("100", Some(100)),
            ("101", None),
            ("-1", None),
            ("lots", None),
            ("", None),
        ] {
            let mut first = local_args(temp_dir.path());
            first.network_api.quic_data_percent = Some(value.to_string());
            first.build().await.unwrap();
            let cfg = local_args(temp_dir.path()).build().await.unwrap();
            assert_eq!(
                // A whole number is written back as an integer, without spaces.
                cfg.network_api.quic_data_percent.as_deref().map(str::trim),
                Some(value.trim()),
                "bare build"
            );
            assert_eq!(cfg.network_api.quic_data_percent(), percent, "{value:?}");
        }
    }

    /// FloorGate runs only on a node that may carry QUIC data: its slot pool
    /// is paid for out of the QUIC buffer budget, which only data paths
    /// draw on.
    #[tokio::test]
    async fn quic_floor_gate_runs_only_while_the_node_may_carry_data() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut cfg = local_args(temp_dir.path())
            .build()
            .await
            .unwrap()
            .network_api;
        cfg.transport_quic = Some("prefer".to_string());
        cfg.quic_data_percent = Some("100".to_string());
        cfg.quic_floor_gate_percent = Some("45".to_string());
        let percent = |cfg: &NetworkApiConfig| {
            cfg.quic_settings_with_memory(1 << 30)
                .expect("an endpoint")
                .floor_gate_percent
        };
        assert_eq!(percent(&cfg), 45);
        cfg.quic_data_percent = Some("0".to_string());
        assert_eq!(percent(&cfg), 0, "no data share");
        cfg.quic_data_percent = Some("100".to_string());
        cfg.transport_quic = Some("shadow".to_string());
        assert_eq!(percent(&cfg), 0, "shadow carries no data");
    }

    /// `quic-floor-gate-percent` (#6641) survives a bare restart as written;
    /// unset reads as the default share, 0 turns FloorGate off, and so does
    /// anything but a whole number from 0 to 100 (someone writing `off` means
    /// off).
    #[tokio::test]
    async fn quic_floor_gate_percent_survives_a_bare_build_and_bad_values_read_as_off() {
        use crate::transport::quic::recycle::floor_gate::DEFAULT_ROLLOUT_PERCENT;
        let temp_dir = tempfile::tempdir().unwrap();
        let cfg = local_args(temp_dir.path()).build().await.unwrap();
        assert_eq!(cfg.network_api.quic_floor_gate_percent, None);
        assert_eq!(
            cfg.network_api.quic_floor_gate_percent(),
            DEFAULT_ROLLOUT_PERCENT
        );
        for (value, percent) in [
            ("0", 0),
            (" 25 ", 25),
            ("100", 100),
            ("101", 0),
            ("off", 0),
            ("false", 0),
            ("-1", 0),
            ("100%", 0),
            ("", 0),
        ] {
            let mut first = local_args(temp_dir.path());
            first.network_api.quic_floor_gate_percent = Some(value.to_string());
            first.build().await.unwrap();
            let cfg = local_args(temp_dir.path()).build().await.unwrap();
            assert_eq!(
                cfg.network_api
                    .quic_floor_gate_percent
                    .as_deref()
                    .map(str::trim),
                Some(value.trim()),
                "bare build"
            );
            assert_eq!(
                cfg.network_api.quic_floor_gate_percent(),
                percent,
                "{value:?}"
            );
        }
    }

    /// An unreadable `quic-floor-gate-percent` is warned about once, not on
    /// every read (it is read from several places at startup), and reads as
    /// 0 every time.
    #[test]
    fn an_unreadable_floor_gate_percent_warns_once_and_reads_as_off() {
        let warned = AtomicBool::new(false);
        assert!(!warned.load(std::sync::atomic::Ordering::Relaxed));
        assert_eq!(super::floor_gate_percent_from("off", &warned), 0);
        assert!(warned.load(std::sync::atomic::Ordering::Relaxed), "warned");
        assert!(!super::first_warning(&warned), "only the first time");
        assert_eq!(super::floor_gate_percent_from("off", &warned), 0);
        // A readable value never warns.
        let quiet = AtomicBool::new(false);
        assert_eq!(super::floor_gate_percent_from(" 30 ", &quiet), 30);
        assert!(super::first_warning(&quiet), "nothing warned before");
    }

    /// The connection limit while the node may carry QUIC data: the default
    /// and any larger setting are lowered to the QUIC connection cap, a
    /// smaller setting is kept, and min-number-of-connections is a floor.
    /// Without data the configured limit always stands.
    #[test]
    fn the_connection_limit_is_lowered_for_quic_memory_only_with_data() {
        const GIB: usize = 1024 * 1024 * 1024;
        let at = |max, min, data, memory| connection_limit_for(max, min, data, memory);
        // The regular-peer default (64) at each host size, with data.
        for (memory, max) in [
            (GIB, 48),
            (2 * GIB, DEFAULT_MAX_CONNECTIONS),
            (4 * GIB, DEFAULT_MAX_CONNECTIONS),
            (8 * GIB, DEFAULT_MAX_CONNECTIONS),
            (7_600 * 1024 * 1024, DEFAULT_MAX_CONNECTIONS),
        ] {
            let limit = at(
                DEFAULT_MAX_CONNECTIONS,
                DEFAULT_MIN_CONNECTIONS,
                true,
                memory,
            );
            assert_eq!(limit.max, max, "{memory}");
            assert_eq!(
                limit.lowered_from,
                (max < DEFAULT_MAX_CONNECTIONS).then_some(DEFAULT_MAX_CONNECTIONS)
            );
        }
        // The gateway default (200) at each host size, with data.
        for (memory, max) in [
            (GIB, 48),
            (2 * GIB, 80),
            (4 * GIB, 161),
            (8 * GIB, DEFAULT_GATEWAY_MAX_CONNECTIONS),
            (7_600 * 1024 * 1024, DEFAULT_GATEWAY_MAX_CONNECTIONS),
        ] {
            let limit = at(
                DEFAULT_GATEWAY_MAX_CONNECTIONS,
                DEFAULT_MIN_CONNECTIONS,
                true,
                memory,
            );
            assert_eq!(limit.max, max, "gateway {memory}");
            assert_eq!(
                limit.lowered_from,
                (max < DEFAULT_GATEWAY_MAX_CONNECTIONS).then_some(DEFAULT_GATEWAY_MAX_CONNECTIONS)
            );
        }
        // Without data nothing is lowered.
        assert_eq!(at(200, 25, false, GIB).max, 200);
        assert_eq!(at(200, 25, false, GIB).lowered_from, None);
        // A setting below the cap is kept; one above it is lowered.
        assert_eq!(at(30, 25, true, GIB).max, 30);
        assert_eq!(at(1000, 25, true, 8 * GIB).max, 323);
        assert_eq!(at(1000, 25, true, 8 * GIB).lowered_from, Some(1000));
        // min-number-of-connections is a floor, on a small host or set high.
        assert_eq!(at(200, 25, true, GIB / 2).max, 25);
        assert_eq!(at(200, 60, true, GIB).max, 60);
        assert_eq!(at(200, 60, true, GIB).lowered_from, Some(200));
        // A floor above the setting does not raise it.
        assert_eq!(at(20, 25, true, GIB / 2).max, 20);
        // Above the cap with nothing lowered (max = min = 60 at 1 GiB, cap 48):
        // still reported, so it is warned about.
        let held = at(60, 60, true, GIB);
        assert_eq!(
            (held.max, held.lowered_from, held.cap),
            (60, None, Some(48))
        );
        assert!(held.above_cap());
        assert!(!at(200, 25, true, GIB).above_cap(), "lowered to the cap");
        assert!(!at(200, 25, false, GIB).above_cap(), "no cap without data");
        assert_eq!(at(200, 25, false, GIB).cap, None);
    }

    /// The node's limit follows its data share: `prefer` with a share above 0
    /// lowers it on a 1 GiB host; a share of 0, `shadow`, or an off endpoint
    /// keeps `DEFAULT_MAX_CONNECTIONS` (64). `prefer` with no `quic-data-percent` takes the release's
    /// share: lowered once the release sets a ramp start. `quic-max-paths`
    /// follows the limit.
    #[tokio::test]
    async fn the_node_lowers_its_connection_limit_only_when_it_may_carry_quic_data() {
        const GIB: usize = 1024 * 1024 * 1024;
        let temp_dir = tempfile::tempdir().unwrap();
        let mut cfg = local_args(temp_dir.path()).build().await.unwrap();
        assert_eq!(cfg.network_api.max_connections, DEFAULT_MAX_CONNECTIONS);
        for (mode, percent, lowered) in [
            ("prefer", Some("5"), true),
            ("prefer", Some("100"), true),
            ("prefer", Some("0"), false),
            (
                "prefer",
                None,
                crate::transport::quic::upgrade::policy::RAMP_START_IS_SET,
            ),
            ("shadow", Some("5"), false),
            ("off", Some("5"), false),
        ] {
            cfg.network_api.transport_quic = Some(mode.to_string());
            cfg.network_api.quic_data_percent = percent.map(str::to_string);
            cfg.network_api.quic_max_paths = None;
            let limit = cfg.network_api.connection_limit_with_memory(GIB);
            let expected = if lowered { 48 } else { DEFAULT_MAX_CONNECTIONS };
            assert_eq!(limit.max, expected, "{mode} {percent:?}");
            assert_eq!(
                cfg.network_api.max_connections, DEFAULT_MAX_CONNECTIONS,
                "the configured value is kept"
            );
        }
        // quic-max-paths 0 turns QUIC paths off: nothing is lowered.
        cfg.network_api.transport_quic = Some("prefer".to_string());
        cfg.network_api.quic_data_percent = Some("5".to_string());
        cfg.network_api.quic_max_paths = Some("0".to_string());
        assert_eq!(
            cfg.network_api.connection_limit_with_memory(GIB).max,
            DEFAULT_MAX_CONNECTIONS
        );
        cfg.network_api.quic_max_paths = Some("10".to_string());
        assert_eq!(cfg.network_api.connection_limit_with_memory(GIB).max, 48);
    }

    /// The node runs with the lowered limit, and `quic-max-paths` follows it:
    /// with data on, a setting far above any host's cap is lowered in the
    /// `NodeConfig` the ring is built from, and the path limit with it.
    #[tokio::test]
    async fn the_node_config_and_quic_max_paths_take_the_lowered_limit() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut args = local_args(temp_dir.path());
        args.network_api.max_connections = Some(1_000_000);
        args.network_api.transport_quic = Some("prefer".to_string());
        args.network_api.quic_data_percent = Some("5".to_string());
        let cfg = args.build().await.unwrap();
        let quic_mem = cfg.effective_quic_memory_limit_bytes();
        let limit = cfg.connection_limit();
        assert!(limit.max < 1_000_000, "{limit:?}");
        assert_eq!(
            cfg.network_api.quic_max_paths_with_memory(quic_mem),
            limit.max
        );
        let node = NodeConfig::new(cfg.clone()).await.unwrap();
        assert_eq!(node.max_number_conn, Some(limit.max));
        // Without data the configured value stands.
        let mut off = cfg;
        off.network_api.quic_data_percent = Some("0".to_string());
        assert_eq!(off.connection_limit().max, 1_000_000);
        assert_eq!(
            off.network_api.quic_max_paths_with_memory(quic_mem),
            1_000_000
        );
    }

    /// Upgrading non-gateway peers whose `config.toml` saved the legacy `200`
    /// default migrate down to `DEFAULT_MAX_CONNECTIONS` (64), while explicit
    /// CLI overrides and custom non-200 values are preserved. Gateways default
    /// to `DEFAULT_GATEWAY_MAX_CONNECTIONS` (200) and keep `200` across reloads.
    #[tokio::test]
    async fn max_connections_sentinel_migration_and_gateway_default() {
        // 1. Fresh non-gateway peer defaults to 64.
        let peer_dir = tempfile::tempdir().unwrap();
        let fresh_peer = local_args(peer_dir.path()).build().await.unwrap();
        assert_eq!(
            fresh_peer.network_api.max_connections,
            DEFAULT_MAX_CONNECTIONS
        );
        assert_eq!(DEFAULT_MAX_CONNECTIONS, 64);

        // 2. Non-gateway peer with persisted legacy `200` migrates to 64 on bare restart.
        let mut legacy = local_args(peer_dir.path());
        legacy.network_api.max_connections = Some(LEGACY_DEFAULT_MAX_CONNECTIONS);
        let built_legacy = legacy.build().await.unwrap();
        assert_eq!(
            built_legacy.network_api.max_connections, LEGACY_DEFAULT_MAX_CONNECTIONS,
            "explicit CLI/env override of 200 must be honored"
        );
        // The flag's 200 is written as a choice and survives a bare restart.
        let kept = local_args(peer_dir.path()).build().await.unwrap();
        assert_eq!(
            kept.network_api.max_connections,
            LEGACY_DEFAULT_MAX_CONNECTIONS
        );
        // A released node wrote 200 as its default, in a file without
        // `config-format` (#6675): that 200 migrates.
        let cfg_path = local_config_toml(peer_dir.path());
        let current = std::fs::read_to_string(&cfg_path).unwrap();
        let released: String = current
            .lines()
            .filter(|line| !line.starts_with(CONFIG_FORMAT_KEY))
            .map(|line| format!("{line}\n"))
            .collect();
        assert_ne!(released, current, "premise: the file carried config-format");
        std::fs::write(&cfg_path, released).unwrap();
        let migrated = local_args(peer_dir.path()).build().await.unwrap();
        assert_eq!(
            migrated.network_api.max_connections, DEFAULT_MAX_CONNECTIONS,
            "persisted legacy 200 must migrate to 64 on bare restart for non-gateway peers"
        );

        // 3. Non-gateway peer with custom non-200 setting (e.g. 120) preserves it.
        let mut custom = local_args(peer_dir.path());
        custom.network_api.max_connections = Some(120);
        custom.build().await.unwrap();
        let reloaded_custom = local_args(peer_dir.path()).build().await.unwrap();
        assert_eq!(reloaded_custom.network_api.max_connections, 120);

        // 4. Fresh gateway defaults to 200 and keeps 200 across bare restarts.
        let gw_dir = tempfile::tempdir().unwrap();
        let mut gw_args = local_args(gw_dir.path());
        gw_args.network_api.is_gateway = true;
        gw_args.network_api.public_address = Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1)));
        gw_args.network_api.public_port = Some(31337);
        let fresh_gw = gw_args.build().await.unwrap();
        assert_eq!(
            fresh_gw.network_api.max_connections,
            DEFAULT_GATEWAY_MAX_CONNECTIONS
        );
        assert_eq!(DEFAULT_GATEWAY_MAX_CONNECTIONS, 200);
        let reloaded_gw = local_args(gw_dir.path()).build().await.unwrap();
        assert!(reloaded_gw.is_gateway);
        assert_eq!(
            reloaded_gw.network_api.max_connections,
            DEFAULT_GATEWAY_MAX_CONNECTIONS
        );

        // 5. Gateway config.toml omitting `max-number-of-connections` gets 200
        //    (even though serde's field default is 64).
        let min_gw_dir = tempfile::tempdir().unwrap();
        let saved_gw_toml = std::fs::read_to_string(local_config_toml(gw_dir.path())).unwrap();
        let stripped_toml: String = saved_gw_toml
            .lines()
            .filter(|line| !line.trim_start().starts_with("max-number-of-connections"))
            .map(|line| format!("{line}\n"))
            .collect();
        assert_eq!(
            stripped_toml, saved_gw_toml,
            "a gateway does not write its default max-number-of-connections (#6675)"
        );
        std::fs::write(local_config_toml(min_gw_dir.path()), stripped_toml).unwrap();
        let min_gw = local_args(min_gw_dir.path()).build().await.unwrap();
        assert!(min_gw.is_gateway);
        assert_eq!(
            min_gw.network_api.max_connections,
            DEFAULT_GATEWAY_MAX_CONNECTIONS
        );

        // 6. Explicit CLI `--max-number-of-connections 64` on a gateway is honored
        //    AND persists across a subsequent bare restart (not overwritten to 200).
        let mut cli_gw = local_args(gw_dir.path());
        cli_gw.network_api.is_gateway = true;
        cli_gw.network_api.public_address = Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1)));
        cli_gw.network_api.public_port = Some(31337);
        cli_gw.network_api.max_connections = Some(64);
        let built_cli_gw = cli_gw.build().await.unwrap();
        assert_eq!(built_cli_gw.network_api.max_connections, 64);
        let restarted_cli_gw = local_args(gw_dir.path()).build().await.unwrap();
        assert!(restarted_cli_gw.is_gateway);
        assert_eq!(
            restarted_cli_gw.network_api.max_connections, 64,
            "explicit max-number-of-connections = 64 on a gateway must survive bare restart"
        );

        // 7. High `min_connections > 64` never inverts `min_connections > max_connections`
        //    on either fresh start or legacy `200` migration.
        let high_min_dir = tempfile::tempdir().unwrap();
        let mut high_min_legacy = local_args(high_min_dir.path());
        high_min_legacy.network_api.min_connections = Some(80);
        high_min_legacy.network_api.max_connections = Some(LEGACY_DEFAULT_MAX_CONNECTIONS);
        let built_high_min = high_min_legacy.build().await.unwrap();
        assert_eq!(built_high_min.network_api.min_connections, 80);
        assert_eq!(built_high_min.network_api.max_connections, 200);
        let restarted_high_min = local_args(high_min_dir.path()).build().await.unwrap();
        assert_eq!(restarted_high_min.network_api.min_connections, 80);
        assert_eq!(
            restarted_high_min.network_api.max_connections, 200,
            "legacy 200 must not migrate below min_connections = 80"
        );

        let fresh_high_min_dir = tempfile::tempdir().unwrap();
        let mut fresh_high_min = local_args(fresh_high_min_dir.path());
        fresh_high_min.network_api.min_connections = Some(80);
        let built_fresh_high_min = fresh_high_min.build().await.unwrap();
        assert_eq!(built_fresh_high_min.network_api.min_connections, 80);
        assert_eq!(
            built_fresh_high_min.network_api.max_connections, 80,
            "default max_connections must clamp up to min_connections"
        );

        // 8. Minimal non-gateway config.toml omitting `max-number-of-connections`
        //    with `min-number-of-connections = 80` must clamp up to 80 (never 64).
        let omitted_high_min_dir = tempfile::tempdir().unwrap();
        let saved_high_min =
            std::fs::read_to_string(local_config_toml(fresh_high_min_dir.path())).unwrap();
        let stripped_high_min: String = saved_high_min
            .lines()
            .filter(|line| !line.trim_start().starts_with("max-number-of-connections"))
            .map(|line| format!("{line}\n"))
            .collect();
        std::fs::write(
            local_config_toml(omitted_high_min_dir.path()),
            stripped_high_min,
        )
        .unwrap();
        let omitted_high_min = local_args(omitted_high_min_dir.path())
            .build()
            .await
            .unwrap();
        assert_eq!(omitted_high_min.network_api.min_connections, 80);
        assert_eq!(
            omitted_high_min.network_api.max_connections, 80,
            "omitted max-number-of-connections must clamp up to min_connections = 80"
        );

        // 9. Peer-to-gateway promotion via `--is-gateway`: persisted peer default
        //    (64) promotes to 200, while explicit CLI `--max-number-of-connections 64`
        //    stays 64.
        let promo_dir = tempfile::tempdir().unwrap();
        let promo_peer = local_args(promo_dir.path()).build().await.unwrap();
        assert_eq!(promo_peer.network_api.max_connections, 64);
        let mut promo_gw = local_args(promo_dir.path());
        promo_gw.network_api.is_gateway = true;
        promo_gw.network_api.public_address = Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 3)));
        promo_gw.network_api.public_port = Some(31337);
        let promoted = promo_gw.build().await.unwrap();
        assert_eq!(
            promoted.network_api.max_connections,
            DEFAULT_GATEWAY_MAX_CONNECTIONS
        );

        let promo_cli_dir = tempfile::tempdir().unwrap();
        let _ = local_args(promo_cli_dir.path()).build().await.unwrap();
        let mut promo_cli_gw = local_args(promo_cli_dir.path());
        promo_cli_gw.network_api.is_gateway = true;
        promo_cli_gw.network_api.public_address = Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 4)));
        promo_cli_gw.network_api.public_port = Some(31337);
        promo_cli_gw.network_api.max_connections = Some(64);
        let promoted_cli = promo_cli_gw.build().await.unwrap();
        assert_eq!(promoted_cli.network_api.max_connections, 64);
    }

    /// `quic-max-paths` (#5940) survives a bare restart, an unparsable value
    /// included (it reads as the default and does not stop the build), a
    /// value on the command line wins over the file, and unset reads as
    /// `max-number-of-connections`.
    #[tokio::test]
    async fn quic_max_paths_survives_a_bare_build_and_defaults_to_max_connections() {
        let temp_dir = tempfile::tempdir().unwrap();
        let cfg = local_args(temp_dir.path()).build().await.unwrap();
        assert_eq!(cfg.network_api.quic_max_paths, None);
        let max_connections = cfg.network_api.max_connections;
        assert_eq!(cfg.network_api.quic_max_paths(), max_connections);

        for (value, limit) in [("3", 3), ("lots", max_connections)] {
            let mut first = local_args(temp_dir.path());
            first.network_api.quic_max_paths = Some(value.to_string());
            first.build().await.unwrap();
            let cfg = local_args(temp_dir.path()).build().await.unwrap();
            assert_eq!(
                cfg.network_api.quic_max_paths.as_deref(),
                Some(value),
                "bare build"
            );
            assert_eq!(cfg.network_api.quic_max_paths(), limit, "{value}");
        }

        let mut cli = local_args(temp_dir.path());
        cli.network_api.quic_max_paths = Some("0".to_string());
        let cfg = cli.build().await.unwrap();
        assert_eq!(
            cfg.network_api.quic_max_paths(),
            0,
            "the command line overrides the file"
        );
    }

    /// `--quic-max-paths` takes a value in either form, accepts one that is
    /// not a number (it is ignored later, with a warning, rather than
    /// refused here), and `--transport-quic shadow` parses. The environment
    /// is not touched: `FREENET_QUIC_MAX_PATHS` and `FREENET_TRANSPORT_QUIC`
    /// go through the same parser as the flags.
    #[test]
    fn quic_flags_parse_from_the_command_line() {
        use clap::Parser as _;
        for (argv, max_paths) in [
            (&["freenet", "--quic-max-paths", "5"][..], "5"),
            (&["freenet", "--quic-max-paths=5"][..], "5"),
            (&["freenet", "--quic-max-paths", "lots"][..], "lots"),
        ] {
            let args = ConfigArgs::try_parse_from(argv).expect("parses");
            assert_eq!(
                args.network_api.quic_max_paths.as_deref(),
                Some(max_paths),
                "{argv:?}"
            );
        }
        let args =
            ConfigArgs::try_parse_from(["freenet", "--transport-quic", "shadow"]).expect("parses");
        assert_eq!(args.network_api.transport_quic.as_deref(), Some("shadow"));
    }

    #[tokio::test]
    async fn cli_total_bandwidth_limit_overrides_file_config() {
        // CLI args still take precedence over the file value: the new merge
        // must use get_or_insert (fill-if-empty), not a blind overwrite.
        let temp_dir = tempfile::tempdir().unwrap();

        let mut first = local_args(temp_dir.path());
        first.network_api.total_bandwidth_limit = Some(100_000_000);
        first.build().await.unwrap();

        let mut second = local_args(temp_dir.path());
        second.network_api.total_bandwidth_limit = Some(50_000_000);
        let cfg = second.build().await.unwrap();

        assert_eq!(
            cfg.network_api.total_bandwidth_limit,
            Some(50_000_000),
            "CLI --total-bandwidth-limit must override the config.toml value"
        );

        // CLI --total-bandwidth-limit 0 overrides a non-zero config.toml value.
        let mut third = local_args(temp_dir.path());
        third.network_api.total_bandwidth_limit = Some(0);
        let cfg_zero = third.build().await.unwrap();
        assert_eq!(
            cfg_zero.network_api.total_bandwidth_limit,
            Some(0),
            "CLI --total-bandwidth-limit 0 must override non-zero config.toml"
        );
        assert_eq!(
            cfg_zero
                .network_api
                .effective_total_bandwidth_limit(false, false),
            None
        );
        // Verify `third.build()` persisted `total_bandwidth_limit = 0` to disk.
        let disk_zero =
            std::fs::read_to_string(cfg_zero.config_file_dir().join("config.toml")).unwrap();
        let table_zero: toml::Table = toml::from_str(&disk_zero).unwrap();
        assert_eq!(
            table_zero["total_bandwidth_limit"].as_integer(),
            Some(0),
            "CLI --total-bandwidth-limit 0 must persist as 0 in config.toml"
        );

        // CLI --total-bandwidth-limit <N> overrides a persisted 0 in config.toml.
        let mut fourth = local_args(temp_dir.path());
        fourth.network_api.total_bandwidth_limit = Some(2_000_000);
        let cfg_cap = fourth.build().await.unwrap();
        assert_eq!(
            cfg_cap.network_api.total_bandwidth_limit,
            Some(2_000_000),
            "CLI --total-bandwidth-limit must override persisted 0 in config.toml"
        );
    }

    #[tokio::test]
    async fn cli_flag_set_on_a_later_run_is_persisted_to_config() {
        // #4275 (B2): config.toml was only written on the first run, so a value
        // passed on the CLI when the file already existed applied for that run
        // but was lost on the next bare restart. It must be persisted instead.
        let temp_dir = tempfile::tempdir().unwrap();

        // First run creates config.toml (no total_bandwidth_limit).
        clap_bare_args(temp_dir.path()).build().await.unwrap();

        // Later run passes a new value on the CLI.
        let mut args = clap_bare_args(temp_dir.path());
        args.network_api.total_bandwidth_limit = Some(50_000_000);
        args.build().await.unwrap();

        // A subsequent bare run must see the persisted value.
        let cfg = clap_bare_args(temp_dir.path()).build().await.unwrap();
        assert_eq!(
            cfg.network_api.total_bandwidth_limit,
            Some(50_000_000),
            "a CLI flag set on a later run must be written back to config.toml"
        );
    }

    #[tokio::test]
    async fn bare_restart_does_not_rewrite_unchanged_config() {
        // The re-persist must only fire when something changed: a no-op restart
        // must leave config.toml byte-identical, so operator hand-edits survive.
        // Uses clap_bare_args (all-None) so the rebuild reads every value back
        // from the file; local_args would re-pick a random network port each
        // build (ConfigArgs::default) and look like a spurious change.
        let temp_dir = tempfile::tempdir().unwrap();
        clap_bare_args(temp_dir.path()).build().await.unwrap();

        let path = local_config_toml(temp_dir.path());
        let before = std::fs::read_to_string(&path).unwrap();
        clap_bare_args(temp_dir.path()).build().await.unwrap();
        let after = std::fs::read_to_string(&path).unwrap();

        assert_eq!(
            before, after,
            "a no-op restart must not rewrite config.toml"
        );
    }

    /// With no config.toml yet, a failed write still fails the build: a node
    /// that cannot keep its config would start from nothing on every boot.
    #[tokio::test]
    async fn a_failed_first_write_of_config_toml_fails_the_build() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_path = local_config_toml(temp_dir.path());
        std::fs::create_dir(config_path.with_extension(format!("{}.toml.tmp", std::process::id())))
            .unwrap();
        assert!(clap_bare_args(temp_dir.path()).build().await.is_err());
        assert!(!config_path.exists());
    }

    #[tokio::test]
    async fn persisting_config_never_truncates_existing_file_on_temp_write_failure() {
        // The config.toml write path must go through a temp file + rename
        // rather than truncating config.toml in place, so a reader (e.g. a
        // second `freenet` process racing this one — see #5132) can never
        // observe an empty or partially-written file. Force a failure in the
        // temp-file write step (by pre-occupying its path with a directory)
        // and verify the destination file survives byte-for-byte untouched.
        let temp_dir = tempfile::tempdir().unwrap();

        // First run creates a real config.toml.
        clap_bare_args(temp_dir.path()).build().await.unwrap();
        let config_path = local_config_toml(temp_dir.path());
        let original = std::fs::read_to_string(&config_path).unwrap();
        assert!(!original.is_empty());

        // Occupy this process's temp path with a directory so the next
        // persist's `File::create` on it fails instead of succeeding. The
        // temp filename embeds the current PID (see the persist code), so
        // it's reproduced here rather than hardcoded.
        std::fs::create_dir(config_path.with_extension(format!("{}.toml.tmp", std::process::id())))
            .unwrap();

        // Change a value so the persist path actually attempts a write.
        let mut args = clap_bare_args(temp_dir.path());
        args.network_api.total_bandwidth_limit = Some(123_456_789);
        let result = args.build().await;

        // A failed REWRITE of an existing file does not fail the build: the
        // node runs with the resolved config and logs a warning (a read-only
        // config dir must not stop a node from starting). A failed first write
        // still fails the build.
        let built =
            result.expect("a failed rewrite of an existing config.toml must not fail build()");
        assert!(
            built.persist_failed.is_some(),
            "the failure must be recorded for `log_config_file_notes`, or it is silent"
        );
        assert_eq!(
            built.network_api.total_bandwidth_limit,
            Some(123_456_789),
            "the node runs with the resolved config"
        );

        let after = std::fs::read_to_string(&config_path).unwrap();
        assert_eq!(
            original, after,
            "a failed persist must leave the existing config.toml completely untouched, \
             never truncated or partially overwritten"
        );
    }

    #[test]
    fn warns_only_about_cached_gateways_absent_from_remote_index() {
        // #4275 (A2): the remote-index replacement must surface — but only —
        // the locally-cached gateways that the index no longer lists, so a
        // manually pinned peer is not dropped silently.
        fn gw(host: &str) -> GatewayConfig {
            GatewayConfig {
                address: Address::Host {
                    host: host.to_string(),
                    port: 31337,
                },
                public_key_path: PathBuf::from("/dev/null"),
                location: None,
                native: false,
            }
        }

        let local = vec![gw("a"), gw("b"), gw("c")];
        let remote = vec![gw("b"), gw("c"), gw("d")];

        // Only "a" is in the local cache but missing from the remote index.
        assert_eq!(
            gateways_dropped_by_remote_replace(&local, &remote),
            vec![Address::Host {
                host: "a".to_string(),
                port: 31337
            }],
        );

        // Remote is a superset / identical → nothing is dropped → no warning.
        assert!(gateways_dropped_by_remote_replace(&local, &local).is_empty());
        assert!(gateways_dropped_by_remote_replace(&[], &remote).is_empty());
    }

    /// `transport_bandwidth_limit` is what a node hands its transport (#6047, #6045):
    /// ignored whenever an effective node-wide `total-bandwidth-limit` applies
    /// (explicit non-zero total, or the 1 MB/s default on regular peers when
    /// `bandwidth-limit` is unset), 0 means unset, and a value below the floor
    /// is raised to it.
    #[tokio::test]
    async fn transport_bandwidth_limit_sanitizes_the_configured_limit() {
        use crate::transport::peer_connection::MIN_BANDWIDTH_LIMIT;
        // The library default leaves the limit unset, as the CLI does: a value
        // here would silently cap callers that pick a faster controller.
        assert_eq!(ConfigArgs::default().network_api.bandwidth_limit, None);
        let temp_dir = tempfile::tempdir().unwrap();
        let mut api = clap_bare_args(temp_dir.path())
            .build()
            .await
            .unwrap()
            .network_api;
        // (bandwidth_limit, total_bandwidth_limit, is_gateway, hosted_mode, expected_effective_total, expected_per_conn)
        let cases = [
            // Regular peer with both omitted gets the 1 MB/s default total cap (#6045).
            (
                None,
                None,
                false,
                false,
                Some(DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT),
                None,
            ),
            // Gateway and hosted-mode server with both omitted stay uncapped.
            (None, None, true, false, None, None),
            (None, None, false, true, None, None),
            // Explicit per-connection bandwidth-limit with omitted total is respected (not overridden by default).
            (Some(500_000), None, false, false, None, Some(500_000)),
            (Some(500_000), None, true, false, None, Some(500_000)),
            (Some(500_000), None, false, true, None, Some(500_000)),
            // bandwidth-limit = 0 means unset, so regular peer still gets default 1 MB/s total cap.
            (
                Some(0),
                None,
                false,
                false,
                Some(DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT),
                None,
            ),
            (Some(0), None, true, false, None, None),
            (Some(0), None, false, true, None, None),
            // Low explicit per-connection limit is raised to MIN_BANDWIDTH_LIMIT.
            (
                Some(1_000),
                None,
                false,
                false,
                None,
                Some(MIN_BANDWIDTH_LIMIT),
            ),
            // Explicit non-zero total overrides per-connection limit on peers, gateways, and hosted nodes alike.
            (
                Some(500_000),
                Some(10_000_000),
                false,
                false,
                Some(10_000_000),
                None,
            ),
            (
                Some(500_000),
                Some(10_000_000),
                true,
                false,
                Some(10_000_000),
                None,
            ),
            (
                Some(500_000),
                Some(10_000_000),
                false,
                true,
                Some(10_000_000),
                None,
            ),
            // Explicit total of 0 disables the node-wide cap; per-connection limit applies if set.
            (None, Some(0), false, false, None, None),
            (Some(500_000), Some(0), false, false, None, Some(500_000)),
            (Some(500_000), Some(0), true, false, None, Some(500_000)),
            (Some(500_000), Some(0), false, true, None, Some(500_000)),
        ];
        for (
            bandwidth_limit,
            total_bandwidth_limit,
            is_gateway,
            hosted_mode,
            expected_total,
            expected_per_conn,
        ) in cases
        {
            api.bandwidth_limit = bandwidth_limit;
            api.total_bandwidth_limit = total_bandwidth_limit;
            assert_eq!(
                api.effective_total_bandwidth_limit(is_gateway, hosted_mode),
                expected_total,
                "effective total: bandwidth_limit {bandwidth_limit:?}, total {total_bandwidth_limit:?}, gw {is_gateway}, hosted {hosted_mode}"
            );
            assert_eq!(
                api.transport_bandwidth_limit(is_gateway, hosted_mode),
                expected_per_conn,
                "per-conn: bandwidth_limit {bandwidth_limit:?}, total {total_bandwidth_limit:?}, gw {is_gateway}, hosted {hosted_mode}"
            );
        }
    }

    /// `total-bandwidth-limit = 0` is no cap, and omitted `total-bandwidth-limit`
    /// defaults to `DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT` (1 MB/s) on regular peers
    /// while leaving gateways and hosted nodes uncapped (#6045), on the path the
    /// node builds its transport from. Both transports read the same two values
    /// (`global_bandwidth_manager`, `transport_bandwidth_limit`), so they
    /// cannot differ.
    #[tokio::test]
    async fn a_total_of_zero_paces_neither_transport() {
        use crate::transport::peer_connection::paced_rate;
        use crate::transport::quic::config::QuicRateLimit;
        const CC: usize = 1_250_000;
        let temp_dir = tempfile::tempdir().unwrap();
        let mut api = clap_bare_args(temp_dir.path())
            .build()
            .await
            .unwrap()
            .network_api;
        // (bandwidth-limit, total, is_gateway, hosted_mode, a pool, the rate both transports pace at)
        let cases = [
            (
                None,
                None,
                false,
                false,
                true,
                Some(DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT),
            ),
            (None, None, true, false, false, None),
            (None, None, false, true, false, None),
            (None, Some(0), false, false, false, None),
            (Some(500_000), Some(0), false, false, false, Some(500_000)),
            (Some(500_000), None, false, false, false, Some(500_000)),
            (None, Some(800_000), false, false, true, Some(800_000)),
            (None, Some(800_000), true, false, true, Some(800_000)),
            (None, Some(800_000), false, true, true, Some(800_000)),
            (
                Some(500_000),
                Some(800_000),
                false,
                false,
                true,
                Some(800_000),
            ),
        ];
        for (bandwidth_limit, total, is_gateway, hosted_mode, pool, expected) in cases {
            api.bandwidth_limit = bandwidth_limit;
            api.total_bandwidth_limit = total;
            api.min_bandwidth_per_connection = Some(1_000);
            let manager = api.global_bandwidth_manager(is_gateway, hosted_mode);
            let limit = api.transport_bandwidth_limit(is_gateway, hosted_mode);
            let udp = paced_rate(
                CC,
                manager.as_ref().map(|m| m.current_per_connection_rate()),
                limit,
            );
            let quic = QuicRateLimit::new(limit, manager.clone()).rate();
            let case = format!(
                "bandwidth-limit {bandwidth_limit:?}, total {total:?}, gw {is_gateway}, hosted {hosted_mode}"
            );
            assert_eq!(manager.is_some(), pool, "{case}");
            assert_eq!(udp, expected.unwrap_or(CC), "UDP: {case}");
            assert_eq!(quic, expected.map(|rate| rate as u64), "QUIC: {case}");
        }

        // Clearing per_connection_limit via GlobalBandwidthManager (dashboard live
        // Unlimited) immediately clears QuicRateLimit even when bandwidth_limit was set.
        let dormant = std::sync::Arc::new(
            crate::transport::global_bandwidth::GlobalBandwidthManager::new(0, None),
        );
        let qr = QuicRateLimit::new(Some(500_000), Some(dormant.clone()));
        assert_eq!(qr.rate(), Some(500_000));
        dormant.clear_per_connection_limit();
        assert_eq!(qr.rate(), None);
    }

    /// A total of 0 logs at INFO that the node-wide cap is disabled, and
    /// nothing else does: an unset total and a non-zero one say nothing. The
    /// node calls the helper where it builds its transport (pinned below).
    #[tokio::test]
    async fn a_total_of_zero_logs_that_it_is_no_limit() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut api = clap_bare_args(temp_dir.path())
            .build()
            .await
            .unwrap()
            .network_api;
        for (total, logs_zero) in [(Some(0), true), (None, false), (Some(800_000), false)] {
            api.total_bandwidth_limit = total;
            let (logs, guard) = crate::util::test_log_capture::install();
            api.log_if_total_bandwidth_limit_is_zero();
            drop(guard);
            let captured = logs.lock().unwrap().clone();
            let logged = captured
                .iter()
                .any(|l| l.starts_with("INFO") && l.contains("total-bandwidth-limit is 0"));
            assert_eq!(logged, logs_zero, "total {total:?}; captured: {captured:?}");
        }
        let source = include_str!("node/network_bridge/p2p_protoc.rs");
        let at = source
            .find("Ok(P2pConnManager {")
            .expect("P2pConnManager::build constructs the manager");
        let start = source
            .find("    pub async fn build(")
            .expect("P2pConnManager::build");
        assert!(start < at, "the literal is inside build");
        let build = &source[start..at];
        // Whitespace stripped, so a rustfmt reflow cannot disarm it.
        let compact: String = build.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            compact.contains("config.config.network_api.log_if_total_bandwidth_limit_is_zero();"),
            "P2pConnManager::build must log explicit total-bandwidth-limit = 0"
        );
    }

    /// The node builds its global pool from
    /// `global_bandwidth_manager(config.is_gateway, config.config.ws_api.hosted_mode)`,
    /// which applies the 1 MB/s default on regular peers, leaves gateways and
    /// hosted nodes uncapped, and reads a total of 0 as unlimited. A cross-file
    /// scrape of the field in `P2pConnManager::build`, as the `bandwidth_limit`
    /// pin below.
    #[test]
    fn p2p_conn_manager_builds_the_pool_from_the_effective_total() {
        let source = include_str!("node/network_bridge/p2p_protoc.rs");
        let at = source
            .find("Ok(P2pConnManager {")
            .expect("P2pConnManager::build constructs the manager");
        let literal = &source[at..];
        let literal = &literal[..literal.find("\n        })").expect("end of the literal")];
        let field = literal
            .split("global_bandwidth: config")
            .nth(1)
            .expect("the manager's global_bandwidth field");
        let compact: String = field.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            compact.starts_with(
                ".config.network_api.global_bandwidth_manager(config.is_gateway,config.config.ws_api.hosted_mode)"
            ),
            "the pool must come from global_bandwidth_manager(config.is_gateway, config.config.ws_api.hosted_mode): {}",
            &compact[..compact.len().min(100)]
        );
    }

    /// The node hands its transport the sanitised limit, not the raw config
    /// value (#6047, #6045). A cross-file scrape scoped to the `bandwidth_limit`
    /// field of the `P2pConnManager` built in `P2pConnManager::build`, so it
    /// cannot be satisfied by this test's own text or by another use of the name.
    #[test]
    fn p2p_conn_manager_takes_the_sanitised_bandwidth_limit() {
        let source = include_str!("node/network_bridge/p2p_protoc.rs");
        let at = source
            .find("Ok(P2pConnManager {")
            .expect("P2pConnManager::build constructs the manager");
        let literal = &source[at..];
        let literal = &literal[..literal.find("\n        })").expect("end of the literal")];
        let field = literal
            .split("bandwidth_limit: config")
            .nth(1)
            .expect("the manager's bandwidth_limit field");
        let compact: String = field.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            compact.starts_with(
                ".config.network_api.transport_bandwidth_limit(config.is_gateway,config.config.ws_api.hosted_mode),"
            ),
            "the transport must get the sanitised per-connection limit: {}",
            &compact[..compact.len().min(100)]
        );
    }

    /// A `ConfigArgs` mirroring a real bare `freenet network` parse: every
    /// optional field unset (None), pointed at `dir` in Local mode. Avoids
    /// `ConfigArgs::default()`, which pre-fills some fields with `Some(..)` that
    /// would MASK the file value on merge and give the guard below a false pass.
    fn clap_bare_args(dir: &Path) -> ConfigArgs {
        ConfigArgs {
            mode: Some(OperationMode::Local),
            network_api: NetworkArgs::default(),
            ws_api: WebsocketApiArgs::default(),
            secrets: Default::default(),
            log_level: None,
            config_paths: ConfigPathsArgs {
                config_dir: Some(dir.to_path_buf()),
                data_dir: Some(dir.to_path_buf()),
                log_dir: Some(dir.to_path_buf()),
            },
            id: None,
            version: false,
            max_blocking_threads: None,
            max_hosting_storage: None,
            hosting_disk_pct: None,
            max_hosting_disk: None,
            hosting_mem_share: None,
            per_user_secret_quota_bytes: None,
            local_delegate_secret_quota_bytes: None,
            per_user_inactive_ttl_secs: None,
            inactive_user_sweep_interval_secs: None,
            module_cache_budget_bytes: None,
            compile_isolation: None,
            enable_event_log: None,
            shutdown_drain_secs: None,
            disable_auto_update: false,
            telemetry: Default::default(),
            otel: Default::default(),
        }
    }

    #[tokio::test]
    async fn disable_auto_update_flag_wires_through_build() {
        // The default (no flag) MUST leave auto-update ENABLED (disable=false).
        // This is the load-bearing default (#4690): a release node must keep
        // updating automatically. Paired with the freenet.rs bin test on the
        // gate helper, this covers the clap-arg -> Config plumbing end.
        let temp = tempfile::tempdir().unwrap();
        let default_cfg = clap_bare_args(temp.path()).build().await.unwrap();
        assert!(
            !default_cfg.disable_auto_update,
            "default must keep auto-update ON"
        );

        // With the flag set on ConfigArgs, it reaches the built Config.
        let temp2 = tempfile::tempdir().unwrap();
        let mut args = clap_bare_args(temp2.path());
        args.disable_auto_update = true;
        let cfg = args.build().await.unwrap();
        assert!(
            cfg.disable_auto_update,
            "--disable-auto-update must reach Config"
        );
    }

    #[test]
    fn disable_auto_update_flag_parses_from_cli() {
        use clap::Parser;
        // Absent → false (auto-update ON — the load-bearing default, #4690).
        let none = ConfigArgs::try_parse_from(["freenet"]).expect("bare parse");
        assert!(!none.disable_auto_update, "no flag → auto-update ON");
        // Present → true (bespoke from-source deployment opt-out).
        let set =
            ConfigArgs::try_parse_from(["freenet", "--disable-auto-update"]).expect("flag parse");
        assert!(set.disable_auto_update, "--disable-auto-update → OFF");
    }

    /// A [`Config`] with EVERY persisted field seeded to a non-default value,
    /// on top of a real `build()` result for the fields that must be genuine
    /// (`secrets`, `config_paths`).
    ///
    /// This is a struct literal with NO `..`, so a new field on `Config` or on
    /// any struct flattened into it fails to COMPILE here until the author
    /// gives it a value. That compile-time gate is what makes all three callers
    /// exhaustive rather than dependent on someone remembering to extend a
    /// hand-written fixture:
    ///
    ///  - [`all_persisted_config_fields_round_trip_through_build`] — does the
    ///    value survive the `config.toml` merge? (#4275)
    ///  - `every_emitted_config_key_is_also_accepted_in_kebab_case` — is the
    ///    key it is written under also accepted hyphenated? (#5124)
    ///  - `emitted_config_toml_keys_keep_their_released_spelling` — is the key
    ///    it is WRITTEN under still the one older releases can read? (#5124)
    ///
    /// # Seed every field to a NON-DEFAULT value, and every `Option` to `Some`
    ///
    /// The compile gate forces you to write *a* value; it cannot force a
    /// *distinct* one, and that is the difference between the guards working
    /// and passing vacuously:
    ///
    ///  - An `Option` carrying `skip_serializing_if` that is seeded `None`
    ///    emits no key at all, so no guard can inspect it. This is the one
    ///    residual hole — nothing but this paragraph stops it.
    ///  - A field seeded to the value it would fall back to anyway round-trips
    ///    byte-identically, so the round-trip guard cannot see a lost binding.
    ///    (The set-equality check in
    ///    `emitted_config_toml_keys_keep_their_released_spelling` does catch
    ///    this for any field that is always emitted, whatever it was seeded
    ///    with.)
    ///
    /// `secrets` is the known exception: it is taken from the real build rather
    /// than seeded, so `nonce` is absent whenever the build left it unset.
    fn config_with_every_field_seeded(base: &Config) -> Config {
        Config {
            mode: OperationMode::Local,
            network_api: NetworkApiConfig {
                address: "10.1.2.3".parse().unwrap(),
                port: 40001,
                public_address: Some("1.2.3.4".parse().unwrap()),
                public_port: Some(40002),
                ignore_protocol_version: false, // #[serde(skip)] — not persisted
                bandwidth_limit: Some(7_000_000),
                total_bandwidth_limit: Some(123_000_000),
                min_bandwidth_per_connection: Some(2_000_000),
                blocked_addresses: Some(
                    std::iter::once("9.9.9.9:1234".parse::<SocketAddr>().unwrap()).collect(),
                ),
                event_loop_channel_capacity: 4096,
                transient_budget: 4097,
                transient_ttl_secs: 61,
                min_connections: 11,
                max_connections: 222,
                streaming_threshold: 131_072,
                ledbat_min_ssthresh: Some(200_000),
                congestion_control: "bbr".to_string(),
                bbr_startup_rate: Some(5_000),
                transport_quic: Some("prefer".to_string()),
                quic_max_paths: Some("17".to_string()),
                quic_data_percent: Some("35".to_string()),
                quic_floor_gate_percent: Some("45".to_string()),
                quic_ignore_crash_breaker: true,
                skip_load_from_network: true,
                // serde-skip: a per-boot migration record, never persisted.
                dropped_persisted_loopback: None,
                ignored_empty_gateways_file: None,
            },
            ws_api: WebsocketApiConfig {
                // Deliberately NOT an auto-derivable address: this guard is
                // about persisted-field round-tripping, so it must not also
                // exercise the migration. Its green therefore says nothing
                // about the sentinel — that is
                // `auto_derivable_addresses_are_exactly_the_ones_this_code_writes`
                // and `re_derivation_preserves_the_address_family`.
                address: "10.1.2.4".parse().unwrap(),
                port: 8123,
                token_ttl_seconds: 4321,
                token_cleanup_interval_seconds: 321,
                allowed_hosts: vec!["my-host".to_string()],
                allowed_source_cidrs: vec!["10.0.0.0/8".parse().unwrap()],
                hosted_mode: true,
                per_user_op_rate_limit: 33,
                per_user_op_burst: 77,
                per_user_export_min_interval_secs: 17,
                hosted_max_active_users: 19,
                custom_domain_targets: vec!["try.example.org".to_string()],
                identity_handoff_source: Some("https://try.example.org".to_string()),
                identity_handoff_origins: vec!["https://web.example.org".to_string()],
                // serde-skip runtime field; repopulated by build() and not
                // asserted in the round-trip (bound to `_` in the destructure).
                secrets_dir: std::path::PathBuf::new(),
                // Runtime-only (`#[serde(skip)]`): describes THIS boot's
                // resolution, so it is deliberately not round-tripped. Seeded
                // non-default anyway so the guard below is not comparing two
                // defaults.
                exposure: WsApiExposure {
                    source: WsApiAddressSource::AutoWidened,
                    dropped_persisted_address: Some(default_listening_address()),
                },
                webapp_cache_dir: default_webapp_cache_dir(),
            },
            secrets: base.secrets.clone(),
            log_level: tracing::log::LevelFilter::Debug,
            config_paths: base.config_paths.clone(),
            peer_id: None,
            gateways: vec![],
            is_gateway: true,
            location: Some(0.5),
            max_blocking_threads: 7,
            max_hosting_storage: 123_456_789,
            hosting_disk_pct: 0.37,
            max_hosting_disk: 9_876_543_210,
            hosting_mem_share: 0.21,
            per_user_secret_quota_bytes: 7_654_321,
            local_delegate_secret_quota_bytes: 5_432_109,
            per_user_inactive_ttl_secs: 1_234_567,
            inactive_user_sweep_interval_secs: 7_200,
            module_cache_budget_bytes: 987_654_321,
            // `off` written in the current format: the one value that must
            // survive here and is dropped from a legacy file.
            compile_isolation: Some(CompileIsolationMode::Off),
            config_format: CONFIG_FORMAT,
            // Non-default on purpose: the seed is Local mode, where the #4968
            // default is ON, so `Some(false)` fails this test if the merge
            // drops the field (it would come back as `None`).
            enable_event_log: Some(false),
            telemetry: TelemetryConfig {
                enabled: true,
                endpoint: "http://example.invalid:4318".to_string(),
                transport_snapshot_interval_secs: 45,
                is_test_environment: false, // #[serde(skip)] — derived from --id
                reference_ping_enabled: true,
                iface_tx_enabled: true,
                prompted: true,
                saved_enabled: true,
                overridden_by_cli_or_env: false,
            },
            otel: OtelConfig {
                enabled: true,
                endpoint: Some("http://example.invalid:4319".to_string()),
                auth_mode: OtelAuthMode::Freenet, // non-default: default is Disabled
                is_test_environment: false,       // #[serde(skip)] — derived from --id
            },
            shutdown_drain_secs: 77,
            disable_auto_update: true, // #[serde(skip)] — see destructure below
            compile_isolation_legacy_off: false, // #[serde(skip)] per-boot record
            hosting_disk_legacy_default: false, // #[serde(skip)] per-boot record
            config_read_fallback: None, // #[serde(skip)] per-boot record
            persist_failed: None,      // #[serde(skip)] per-boot record
        }
    }

    /// `freenet service report` redaction (#6516), against every key the node
    /// writes: each is classified on purpose (allowlisted, or listed as
    /// redacted with a reason), no seeded identifying value survives, and
    /// every allowlist entry is a key the node really writes, so a renamed
    /// field cannot leave a dead entry behind while its new name goes
    /// unreviewed.
    #[tokio::test]
    async fn report_redaction_classifies_every_emitted_key() {
        use report_redaction::{
            KNOWN_REDACTED_CONFIG_KEYS, LOCAL_ONLY_ADDRESS_KEYS, REDACTED, SAFE_CONFIG_KEYS,
            normalize_config_key, redact_config,
        };
        let temp_dir = tempfile::tempdir().unwrap();
        let base = clap_bare_args(temp_dir.path()).build().await.unwrap();
        let seeded = config_with_every_field_seeded(&base);
        let emitted = toml::to_string(&seeded).unwrap();
        let emitted_keys: Vec<String> = toml::from_str::<toml::Table>(&emitted)
            .unwrap()
            .keys()
            .map(|k| normalize_config_key(k))
            .collect();
        let known_redacted: Vec<&str> =
            KNOWN_REDACTED_CONFIG_KEYS.iter().map(|(k, _)| *k).collect();

        for key in &emitted_keys {
            let classes = [
                SAFE_CONFIG_KEYS.contains(&key.as_str()),
                LOCAL_ONLY_ADDRESS_KEYS.contains(&key.as_str()),
                known_redacted.contains(&key.as_str()),
            ];
            assert_eq!(
                classes.iter().filter(|c| **c).count(),
                1,
                "`{key}` must be in exactly one of SAFE_CONFIG_KEYS, \
                 LOCAL_ONLY_ADDRESS_KEYS and KNOWN_REDACTED_CONFIG_KEYS \
                 (in: {classes:?})"
            );
        }
        for key in SAFE_CONFIG_KEYS.iter().chain(LOCAL_ONLY_ADDRESS_KEYS) {
            assert!(
                emitted_keys.iter().any(|k| k == key),
                "allowlisted `{key}` is not a key the node writes"
            );
        }

        let out = redact_config(&emitted);
        let table: toml::Table = toml::from_str(&out).unwrap();
        for (key, value) in &table {
            let key = normalize_config_key(key);
            if known_redacted.contains(&key.as_str()) {
                assert_eq!(value.as_str(), Some(REDACTED), "`{key}`:\n{out}");
            }
        }
        let temp_path = temp_dir.path().to_string_lossy().to_string();
        for seeded_value in [
            "10.1.2.3",
            "10.1.2.4",
            "40001",
            "40002",
            "1.2.3.4",
            "9.9.9.9",
            "my-host",
            "10.0.0.0/8",
            "example.org",
            "example.invalid",
            temp_path.as_str(),
        ] {
            assert!(
                !out.contains(seeded_value),
                "`{seeded_value}` survived:\n{out}"
            );
        }
    }

    /// The connection-count help must state the defaults the node runs with
    /// (#6133: `--min-number-of-connections` said 10 while the node used 25).
    #[test]
    fn connection_count_help_states_the_default_constants() {
        use clap::CommandFactory;

        let command = NetworkArgs::command();
        for (flag, default_sentence) in [
            (
                "min-number-of-connections",
                format!("Defaults to {DEFAULT_MIN_CONNECTIONS}"),
            ),
            (
                "max-number-of-connections",
                format!(
                    "Default: {DEFAULT_MAX_CONNECTIONS} for regular peers, \
                     {DEFAULT_GATEWAY_MAX_CONNECTIONS} for gateways"
                ),
            ),
        ] {
            let arg = command
                .get_arguments()
                .find(|arg| arg.get_long() == Some(flag))
                .expect("flag exists");
            let short = arg.get_help().expect("-h text").to_string();
            let long = arg
                .get_long_help()
                .map_or_else(|| short.clone(), ToString::to_string);
            for help in [short, long] {
                assert!(
                    help.contains(&default_sentence),
                    "--{flag} help must say {default_sentence:?}: {help}"
                );
            }
        }
    }

    #[tokio::test]
    async fn all_persisted_config_fields_round_trip_through_build() {
        // #4275 guard against the recurring bug class (#3890, #4275): build()'s
        // field-by-field merge silently drops any persisted field it doesn't
        // list. Seeds a non-default value for EVERY persisted field, writes it,
        // rebuilds from a clap-bare ConfigArgs, and asserts each one survives.
        //
        // The destructuring below has NO `..`: adding a field to any of these
        // structs fails to COMPILE until the author classifies it (round-trips
        // -> merge + assert; skip-by-design -> bind to `_`). Keeps it honest.
        let temp_dir = tempfile::tempdir().unwrap();

        // Valid base build: creates the on-disk secret files (and gives us real
        // secrets + resolved paths) that the rebuild will read back.
        let base = clap_bare_args(temp_dir.path()).build().await.unwrap();

        let seed = config_with_every_field_seeded(&base);

        std::fs::write(
            local_config_toml(temp_dir.path()),
            toml::to_string(&seed).unwrap(),
        )
        .unwrap();

        let rebuilt = clap_bare_args(temp_dir.path()).build().await.unwrap();

        // Exhaustive destructure — NO `..`. A new Config field must be handled here.
        let Config {
            mode,
            network_api,
            ws_api,
            secrets: _, // key material, not config
            log_level,
            config_paths: _, // re-resolved per process (temp dir)
            peer_id: _,      // derived from public addr/port
            gateways: _,     // lives in gateways.toml
            is_gateway,
            location,
            max_blocking_threads,
            max_hosting_storage,
            hosting_disk_pct,
            max_hosting_disk,
            hosting_mem_share,
            per_user_secret_quota_bytes,
            local_delegate_secret_quota_bytes,
            per_user_inactive_ttl_secs,
            inactive_user_sweep_interval_secs,
            module_cache_budget_bytes,
            compile_isolation,
            config_format,
            enable_event_log,
            telemetry,
            otel,
            shutdown_drain_secs,
            // #[serde(skip)] runtime CLI/env flag — set from --disable-auto-update
            // at build() time, intentionally not persisted, so it does not
            // round-trip through config.toml (#4690).
            disable_auto_update: _,
            // #[serde(skip)] per-boot records of what build() did with the file,
            // replayed by `log_config_file_notes`; not config.
            compile_isolation_legacy_off: _,
            hosting_disk_legacy_default: _,
            config_read_fallback: _,
            persist_failed: _,
        } = rebuilt;

        assert_eq!(mode, seed.mode, "mode");
        assert_eq!(log_level, seed.log_level, "log_level");
        assert_eq!(is_gateway, seed.is_gateway, "is_gateway");
        assert_eq!(location, seed.location, "location");
        assert_eq!(
            max_blocking_threads, seed.max_blocking_threads,
            "max_blocking_threads"
        );
        assert_eq!(
            max_hosting_storage, seed.max_hosting_storage,
            "max_hosting_storage"
        );
        assert_eq!(hosting_disk_pct, seed.hosting_disk_pct, "hosting_disk_pct");
        assert_eq!(max_hosting_disk, seed.max_hosting_disk, "max_hosting_disk");
        assert_eq!(
            hosting_mem_share, seed.hosting_mem_share,
            "hosting_mem_share"
        );
        assert_eq!(
            per_user_secret_quota_bytes, seed.per_user_secret_quota_bytes,
            "per_user_secret_quota_bytes"
        );
        assert_eq!(
            local_delegate_secret_quota_bytes, seed.local_delegate_secret_quota_bytes,
            "local_delegate_secret_quota_bytes"
        );
        assert_eq!(
            per_user_inactive_ttl_secs, seed.per_user_inactive_ttl_secs,
            "per_user_inactive_ttl_secs"
        );
        assert_eq!(
            inactive_user_sweep_interval_secs, seed.inactive_user_sweep_interval_secs,
            "inactive_user_sweep_interval_secs"
        );
        assert_eq!(
            module_cache_budget_bytes, seed.module_cache_budget_bytes,
            "module_cache_budget_bytes"
        );
        assert_eq!(
            compile_isolation, seed.compile_isolation,
            "compile_isolation"
        );
        assert_eq!(config_format, CONFIG_FORMAT, "config_format");
        assert_eq!(
            enable_event_log, seed.enable_event_log,
            "enable_event_log (#4968) — an explicit setting must survive the \
             config.toml merge, or an operator's opt-in is silently reverted"
        );
        assert_eq!(
            shutdown_drain_secs, seed.shutdown_drain_secs,
            "shutdown_drain_secs"
        );
        let OtelConfig {
            enabled: otel_enabled,
            endpoint: otel_endpoint,
            auth_mode: otel_auth_mode,
            is_test_environment: _, // serde-skip, derived from --id
        } = otel;
        assert_eq!(otel_enabled, seed.otel.enabled, "otel.enabled");
        assert_eq!(
            otel_endpoint, seed.otel.endpoint,
            "otel.endpoint — an operator's collector URL must survive the \
             config.toml merge"
        );
        assert_eq!(
            otel_auth_mode, seed.otel.auth_mode,
            "otel.auth_mode — an operator's explicit choice must survive the \
             config.toml merge, or auth silently reverts on restart"
        );

        let NetworkApiConfig {
            address,
            port,
            public_address,
            public_port,
            ignore_protocol_version: _, // serde-skip
            bandwidth_limit,
            total_bandwidth_limit,
            min_bandwidth_per_connection,
            blocked_addresses,
            event_loop_channel_capacity,
            transient_budget,
            transient_ttl_secs,
            min_connections,
            max_connections,
            streaming_threshold,
            ledbat_min_ssthresh,
            congestion_control,
            bbr_startup_rate,
            transport_quic,
            quic_max_paths,
            quic_data_percent,
            quic_floor_gate_percent,
            quic_ignore_crash_breaker,
            skip_load_from_network,
            dropped_persisted_loopback: _, // serde-skip: per-boot migration record
            ignored_empty_gateways_file: _, // serde-skip: per-boot warning record
        } = network_api;
        assert_eq!(address, seed.network_api.address, "network_api.address");
        assert_eq!(port, seed.network_api.port, "network_api.port");
        assert_eq!(
            public_address, seed.network_api.public_address,
            "public_address"
        );
        assert_eq!(public_port, seed.network_api.public_port, "public_port");
        assert_eq!(
            bandwidth_limit, seed.network_api.bandwidth_limit,
            "bandwidth_limit"
        );
        assert_eq!(
            total_bandwidth_limit, seed.network_api.total_bandwidth_limit,
            "total_bandwidth_limit"
        );
        assert_eq!(
            min_bandwidth_per_connection, seed.network_api.min_bandwidth_per_connection,
            "min_bandwidth_per_connection"
        );
        assert_eq!(
            blocked_addresses, seed.network_api.blocked_addresses,
            "blocked_addresses"
        );
        assert_eq!(
            event_loop_channel_capacity, seed.network_api.event_loop_channel_capacity,
            "event_loop_channel_capacity"
        );
        assert_eq!(
            transient_budget, seed.network_api.transient_budget,
            "transient_budget"
        );
        assert_eq!(
            transient_ttl_secs, seed.network_api.transient_ttl_secs,
            "transient_ttl_secs"
        );
        assert_eq!(
            min_connections, seed.network_api.min_connections,
            "min_connections"
        );
        assert_eq!(
            max_connections, seed.network_api.max_connections,
            "max_connections"
        );
        assert_eq!(
            streaming_threshold, seed.network_api.streaming_threshold,
            "streaming_threshold"
        );
        assert_eq!(
            ledbat_min_ssthresh, seed.network_api.ledbat_min_ssthresh,
            "ledbat_min_ssthresh"
        );
        assert_eq!(
            congestion_control, seed.network_api.congestion_control,
            "congestion_control"
        );
        assert_eq!(
            bbr_startup_rate, seed.network_api.bbr_startup_rate,
            "bbr_startup_rate"
        );
        assert_eq!(
            quic_ignore_crash_breaker, seed.network_api.quic_ignore_crash_breaker,
            "quic_ignore_crash_breaker"
        );
        assert_eq!(
            transport_quic, seed.network_api.transport_quic,
            "transport_quic"
        );
        assert_eq!(
            quic_max_paths, seed.network_api.quic_max_paths,
            "quic_max_paths"
        );
        assert_eq!(
            quic_data_percent, seed.network_api.quic_data_percent,
            "quic_data_percent"
        );
        assert_eq!(
            quic_floor_gate_percent, seed.network_api.quic_floor_gate_percent,
            "quic_floor_gate_percent"
        );
        assert_eq!(
            skip_load_from_network, seed.network_api.skip_load_from_network,
            "skip_load_from_network"
        );

        let WebsocketApiConfig {
            address: ws_address,
            port: ws_port,
            token_ttl_seconds,
            token_cleanup_interval_seconds,
            allowed_hosts,
            allowed_source_cidrs,
            hosted_mode,
            per_user_op_rate_limit,
            per_user_op_burst,
            per_user_export_min_interval_secs,
            hosted_max_active_users,
            custom_domain_targets,
            identity_handoff_source,
            identity_handoff_origins,
            secrets_dir: _, // serde-skip runtime field, repopulated by build()
            // serde-skip runtime field, repopulated by build() from
            // `default_webapp_cache_dir()` (env-overridable).
            webapp_cache_dir: _,
            // serde-skip runtime field: how THIS boot resolved the client-API
            // bind. Not config — it is an output of `build()`, re-derived every
            // boot — so it deliberately does not round-trip. Its own coverage
            // is `build_records_the_exposure_decision_for_later_reporting`.
            exposure: _,
        } = ws_api;
        assert_eq!(ws_address, seed.ws_api.address, "ws_api.address");
        assert_eq!(ws_port, seed.ws_api.port, "ws_api.port");
        assert_eq!(
            token_ttl_seconds, seed.ws_api.token_ttl_seconds,
            "token_ttl_seconds"
        );
        assert_eq!(
            token_cleanup_interval_seconds, seed.ws_api.token_cleanup_interval_seconds,
            "token_cleanup_interval_seconds"
        );
        assert_eq!(allowed_hosts, seed.ws_api.allowed_hosts, "allowed_hosts");
        assert_eq!(
            allowed_source_cidrs, seed.ws_api.allowed_source_cidrs,
            "allowed_source_cidrs"
        );
        assert_eq!(hosted_mode, seed.ws_api.hosted_mode, "ws_api.hosted_mode");
        assert_eq!(
            per_user_op_rate_limit, seed.ws_api.per_user_op_rate_limit,
            "ws_api.per_user_op_rate_limit"
        );
        assert_eq!(
            per_user_op_burst, seed.ws_api.per_user_op_burst,
            "ws_api.per_user_op_burst"
        );
        assert_eq!(
            per_user_export_min_interval_secs, seed.ws_api.per_user_export_min_interval_secs,
            "ws_api.per_user_export_min_interval_secs"
        );
        assert_eq!(
            hosted_max_active_users, seed.ws_api.hosted_max_active_users,
            "ws_api.hosted_max_active_users"
        );
        assert_eq!(
            custom_domain_targets, seed.ws_api.custom_domain_targets,
            "ws_api.custom_domain_targets"
        );
        assert_eq!(
            identity_handoff_source, seed.ws_api.identity_handoff_source,
            "ws_api.identity_handoff_source"
        );
        assert_eq!(
            identity_handoff_origins, seed.ws_api.identity_handoff_origins,
            "ws_api.identity_handoff_origins"
        );

        let TelemetryConfig {
            enabled,
            endpoint,
            transport_snapshot_interval_secs,
            is_test_environment: _, // serde-skip, derived from --id
            reference_ping_enabled,
            iface_tx_enabled,
            prompted,
            saved_enabled: _,            // serde-skip, derived at build time
            overridden_by_cli_or_env: _, // serde-skip, derived at build time
        } = telemetry;
        assert_eq!(enabled, seed.telemetry.enabled, "telemetry.enabled");
        assert_eq!(endpoint, seed.telemetry.endpoint, "telemetry.endpoint");
        assert_eq!(
            transport_snapshot_interval_secs, seed.telemetry.transport_snapshot_interval_secs,
            "transport_snapshot_interval_secs"
        );
        assert_eq!(
            reference_ping_enabled, seed.telemetry.reference_ping_enabled,
            "reference_ping_enabled"
        );
        assert_eq!(
            iface_tx_enabled, seed.telemetry.iface_tx_enabled,
            "iface_tx_enabled"
        );
        assert_eq!(prompted, seed.telemetry.prompted, "telemetry.prompted");
    }

    #[tokio::test]
    async fn module_cache_budget_old_auto_sentinel_re_derives_but_explicit_values_persist() {
        // #4864 and desktop-memory-profile upgrade migration:
        // - The historical 1.5 GiB clamp (1_610_612_736) re-derives for both
        //   Desktop and Server profiles.
        // - On Desktop peers, the pre-profile full-RAM auto-derived default
        //   (`default_module_cache_budget_bytes()`) also re-derives to the
        //   Desktop profile default so upgrading desktop nodes shed their old
        //   multi-GiB budget automatically.
        // - Any other persisted value (an explicit operator choice) persists
        //   unchanged, and an explicit CLI override always wins.
        let desktop_default = crate::wasm_runtime::default_module_cache_budget_bytes_for_profile(
            MemoryProfile::Desktop,
        );
        let server_default = crate::wasm_runtime::default_module_cache_budget_bytes();

        async fn rebuilt_budget(
            seed: Option<usize>,
            is_gateway: bool,
            cli_override: Option<usize>,
        ) -> usize {
            let temp_dir = tempfile::tempdir().unwrap();
            let mut base_args = clap_bare_args(temp_dir.path());
            if is_gateway {
                base_args.network_api.is_gateway = true;
                base_args.network_api.public_address = Some("1.2.3.4".parse().unwrap());
                base_args.network_api.public_port = Some(31337);
                base_args.network_api.location = Some(0.5);
            }
            let mut base = base_args.build().await.unwrap();
            // A file a released node wrote: these sentinels are its old
            // defaults only below `PRESENCE_CONFIG_FORMAT` (#6675).
            base.config_format = LEGACY_CONFIG_FORMAT;
            let toml_str = match seed {
                Some(v) => {
                    base.module_cache_budget_bytes = v;
                    toml::to_string(&base).unwrap()
                }
                None => toml::to_string(&base)
                    .unwrap()
                    .lines()
                    .filter(|l| !l.trim_start().starts_with("module-cache-budget-bytes"))
                    .collect::<Vec<_>>()
                    .join("\n"),
            };
            std::fs::write(local_config_toml(temp_dir.path()), toml_str).unwrap();
            let mut rebuild_args = clap_bare_args(temp_dir.path());
            rebuild_args.network_api.is_gateway = is_gateway;
            rebuild_args.module_cache_budget_bytes = cli_override;
            rebuild_args
                .build()
                .await
                .unwrap()
                .module_cache_budget_bytes
        }

        // 1. Desktop: old 1.5 GiB sentinel re-derives to the Desktop default.
        let desktop_from_sentinel = rebuilt_budget(Some(1_610_612_736), false, None).await;
        assert_eq!(
            desktop_from_sentinel, desktop_default,
            "desktop peer with old 1.5 GiB sentinel must re-derive to the Desktop default"
        );

        // 2. Desktop: pre-profile full-RAM auto default re-derives to Desktop default.
        let desktop_from_old_auto = rebuilt_budget(Some(server_default), false, None).await;
        assert_eq!(
            desktop_from_old_auto, desktop_default,
            "desktop peer upgrading from pre-profile auto default must migrate to Desktop default"
        );

        // 3. Desktop: explicit non-sentinel persisted value survives unchanged.
        let explicit = 777_000_000usize;
        let desktop_from_explicit = rebuilt_budget(Some(explicit), false, None).await;
        assert_eq!(
            desktop_from_explicit, explicit,
            "an explicit non-sentinel operator value must round-trip unchanged"
        );

        // 4. Desktop: explicit CLI override wins even if it equals the old server default.
        let desktop_from_cli =
            rebuilt_budget(Some(desktop_default), false, Some(server_default)).await;
        assert_eq!(
            desktop_from_cli, server_default,
            "an explicit CLI override must win over file config and profile defaults"
        );

        // 5. Desktop: absent key derives to the Desktop default.
        let desktop_from_absent = rebuilt_budget(None, false, None).await;
        assert_eq!(
            desktop_from_absent, desktop_default,
            "an absent field on a desktop peer must resolve to the Desktop default"
        );

        // 6. Server (gateway): old 1.5 GiB sentinel re-derives to the full Server default
        //    even on a bare restart where `is_gateway = true` comes only from config.toml.
        {
            let temp_dir = tempfile::tempdir().unwrap();
            let mut gw_args = clap_bare_args(temp_dir.path());
            gw_args.network_api.is_gateway = true;
            gw_args.network_api.public_address = Some("1.2.3.4".parse().unwrap());
            gw_args.network_api.public_port = Some(31337);
            gw_args.network_api.location = Some(0.5);
            let mut base = gw_args.build().await.unwrap();
            base.config_format = LEGACY_CONFIG_FORMAT;
            base.module_cache_budget_bytes = 1_610_612_736;
            std::fs::write(
                local_config_toml(temp_dir.path()),
                toml::to_string(&base).unwrap(),
            )
            .unwrap();
            let bare_rebuilt = clap_bare_args(temp_dir.path()).build().await.unwrap();
            assert_eq!(bare_rebuilt.memory_profile(), MemoryProfile::Server);
            assert_eq!(
                bare_rebuilt.module_cache_budget_bytes, server_default,
                "bare restart of a persisted gateway must re-derive the Server default"
            );
        }

        // 7. Bare restart of a persisted hosted-mode node keeps the Server default.
        {
            let temp_dir = tempfile::tempdir().unwrap();
            let mut hosted_args = clap_bare_args(temp_dir.path());
            hosted_args.ws_api.hosted_mode = Some(true);
            let built = hosted_args.build().await.unwrap();
            assert_eq!(built.module_cache_budget_bytes, server_default);
            let bare_rebuilt = clap_bare_args(temp_dir.path()).build().await.unwrap();
            assert_eq!(bare_rebuilt.memory_profile(), MemoryProfile::Server);
            assert_eq!(
                bare_rebuilt.module_cache_budget_bytes, server_default,
                "bare restart of a persisted hosted-mode server must keep the Server default"
            );
        }

        // 8. Promoting a Desktop peer to Gateway or Hosted mode must re-derive the
        //    Server budget instead of staying pinned at the 64 MiB Desktop auto-default.
        {
            let gw_dir = tempfile::tempdir().unwrap();
            let desktop = clap_bare_args(gw_dir.path()).build().await.unwrap();
            assert_eq!(desktop.module_cache_budget_bytes, desktop_default);

            let mut promote_gw = clap_bare_args(gw_dir.path());
            promote_gw.network_api.is_gateway = true;
            promote_gw.network_api.public_address = Some("1.2.3.4".parse().unwrap());
            promote_gw.network_api.public_port = Some(31337);
            promote_gw.network_api.location = Some(0.5);
            let promoted_gw = promote_gw.build().await.unwrap();
            assert_eq!(promoted_gw.memory_profile(), MemoryProfile::Server);
            assert_eq!(
                promoted_gw.module_cache_budget_bytes, server_default,
                "promoting a Desktop peer to Gateway must re-derive the Server budget"
            );

            let hosted_dir = tempfile::tempdir().unwrap();
            let desktop = clap_bare_args(hosted_dir.path()).build().await.unwrap();
            assert_eq!(desktop.module_cache_budget_bytes, desktop_default);

            let mut promote_hosted = clap_bare_args(hosted_dir.path());
            promote_hosted.ws_api.hosted_mode = Some(true);
            let promoted_hosted = promote_hosted.build().await.unwrap();
            assert_eq!(promoted_hosted.memory_profile(), MemoryProfile::Server);
            assert_eq!(
                promoted_hosted.module_cache_budget_bytes, server_default,
                "promoting a Desktop peer to hosted mode must re-derive the Server budget"
            );
        }
    }

    #[test]
    fn memory_profile_from_roles_and_effective_limits() {
        const MIB: usize = 1024 * 1024;
        const GIB: usize = 1024 * MIB;

        assert_eq!(
            MemoryProfile::from_roles(false, false),
            MemoryProfile::Desktop
        );
        assert_eq!(
            MemoryProfile::from_roles(true, false),
            MemoryProfile::Server
        );
        assert_eq!(
            MemoryProfile::from_roles(false, true),
            MemoryProfile::Server
        );
        assert_eq!(MemoryProfile::from_roles(true, true), MemoryProfile::Server);

        // Desktop caps large hosts at 512 MiB resident / 2 GiB QUIC, and never
        // raises a smaller host or cgroup limit (including exact boundaries and 0).
        assert_eq!(MemoryProfile::Desktop.effective_memory_limit(0), 0);
        assert_eq!(
            MemoryProfile::Desktop.effective_memory_limit(DESKTOP_MEMORY_LIMIT_BYTES),
            DESKTOP_MEMORY_LIMIT_BYTES
        );
        assert_eq!(
            MemoryProfile::Desktop.effective_memory_limit(64 * GIB),
            512 * MIB
        );
        assert_eq!(
            MemoryProfile::Desktop.effective_memory_limit(256 * MIB),
            256 * MIB
        );
        assert_eq!(MemoryProfile::Desktop.effective_quic_memory_limit(0), 0);
        assert_eq!(
            MemoryProfile::Desktop.effective_quic_memory_limit(DESKTOP_QUIC_MEMORY_LIMIT_BYTES),
            DESKTOP_QUIC_MEMORY_LIMIT_BYTES
        );
        assert_eq!(
            MemoryProfile::Desktop.effective_quic_memory_limit(64 * GIB),
            2 * GIB
        );
        assert_eq!(MemoryProfile::Desktop.effective_quic_memory_limit(GIB), GIB);

        // Server leaves host/cgroup RAM uncapped.
        assert_eq!(
            MemoryProfile::Server.effective_memory_limit(64 * GIB),
            64 * GIB
        );
        assert_eq!(
            MemoryProfile::Server.effective_quic_memory_limit(64 * GIB),
            64 * GIB
        );
    }

    #[test]
    fn resolve_pool_size_for_profile_caps_desktop_but_honors_override() {
        // Desktop clamps core-derived pool size to DESKTOP_MAX_RUNTIME_POOL_SIZE (2).
        assert_eq!(
            resolve_pool_size_for_profile(Some(20), None, MemoryProfile::Desktop).get(),
            DESKTOP_MAX_RUNTIME_POOL_SIZE
        );
        assert_eq!(
            resolve_pool_size_for_profile(Some(2), None, MemoryProfile::Desktop).get(),
            1
        );
        assert_eq!(
            resolve_pool_size_for_profile(Some(1), None, MemoryProfile::Desktop).get(),
            1
        );
        assert_eq!(
            resolve_pool_size_for_profile(None, None, MemoryProfile::Desktop).get(),
            DESKTOP_MAX_RUNTIME_POOL_SIZE
        );
        // Explicit env override still works on Desktop up to MAX_RUNTIME_POOL_SIZE.
        assert_eq!(
            resolve_pool_size_for_profile(Some(20), Some(8), MemoryProfile::Desktop).get(),
            8
        );
        // Server keeps full parallelism up to MAX_RUNTIME_POOL_SIZE (16).
        assert_eq!(
            resolve_pool_size_for_profile(Some(20), None, MemoryProfile::Server).get(),
            MAX_RUNTIME_POOL_SIZE
        );
    }

    #[tokio::test]
    async fn desktop_quic_profile_preserves_default_connections_while_capping_memory() {
        // 2 GiB QUIC cap preserves full default peer connectivity (>= 64).
        let cap_at_desktop =
            crate::transport::quic::config::quic_connection_cap(DESKTOP_QUIC_MEMORY_LIMIT_BYTES);
        assert!(
            cap_at_desktop >= DEFAULT_MAX_CONNECTIONS,
            "DESKTOP_QUIC_MEMORY_LIMIT_BYTES must support at least DEFAULT_MAX_CONNECTIONS \
             ({DEFAULT_MAX_CONNECTIONS}), got {cap_at_desktop}"
        );

        let dir = tempfile::tempdir().unwrap();
        let mut args = clap_bare_args(dir.path());
        args.network_api.transport_quic = Some("prefer".to_string());
        let desktop_cfg = args.build().await.unwrap();
        let quic = desktop_cfg.quic_settings().expect("QUIC enabled");
        assert!(
            quic.memory_limit <= DESKTOP_QUIC_MEMORY_LIMIT_BYTES,
            "desktop QUIC memory_limit {} must not exceed DESKTOP_QUIC_MEMORY_LIMIT_BYTES ({})",
            quic.memory_limit,
            DESKTOP_QUIC_MEMORY_LIMIT_BYTES
        );
        // Host-independent check: at the 2 GiB desktop cap, DEFAULT_MAX_CONNECTIONS
        // (64) is preserved, and on the live host `connection_limit()` matches
        // `connection_limit_with_memory(quic.memory_limit)`.
        assert_eq!(
            desktop_cfg
                .network_api
                .connection_limit_with_memory(DESKTOP_QUIC_MEMORY_LIMIT_BYTES)
                .max,
            DEFAULT_MAX_CONNECTIONS,
            "desktop 2 GiB QUIC cap must not lower DEFAULT_MAX_CONNECTIONS"
        );
        assert_eq!(
            desktop_cfg.connection_limit().max,
            desktop_cfg
                .network_api
                .connection_limit_with_memory(quic.memory_limit)
                .max
        );

        // Verify NodeConfig::quic_settings() threads the capped desktop limit,
        // direct `node.is_gateway = true` stays consistent across NodeConfig
        // helpers, and NodeConfig::is_gateway() flips Config + module budget
        // + max_number_conn to Server.
        let mut node = NodeConfig::new(desktop_cfg).await.unwrap();
        assert_eq!(node.memory_profile(), MemoryProfile::Desktop);
        let node_quic = node.quic_settings().expect("NodeConfig QUIC enabled");
        assert!(node_quic.memory_limit <= DESKTOP_QUIC_MEMORY_LIMIT_BYTES);

        node.is_gateway = true;
        assert_eq!(node.memory_profile(), MemoryProfile::Server);
        assert_eq!(
            node.effective_quic_memory_limit_bytes(),
            MemoryProfile::Server.effective_quic_memory_limit(
                crate::wasm_runtime::read_total_ram_bytes().unwrap_or(QUIC_FALLBACK_TOTAL_RAM)
            )
        );
        assert_eq!(
            node.quic_settings().expect("QUIC enabled").memory_limit,
            node.effective_quic_memory_limit_bytes()
        );

        // Calling `node.is_gateway()` even after `node.is_gateway = true`
        // still upgrades the embedded Config and module cache budget to Server.
        node.is_gateway();
        assert_eq!(node.memory_profile(), MemoryProfile::Server);
        assert_eq!(node.config().memory_profile(), MemoryProfile::Server);
        assert_eq!(
            node.config().module_cache_budget_bytes,
            crate::wasm_runtime::default_module_cache_budget_bytes()
        );

        // Verify `NodeConfig::is_gateway()` also refreshes `max_number_conn`
        // when the initial Desktop build clamped an explicit >80 connection
        // count down to the 2 GiB desktop QUIC cap.
        let dir2 = tempfile::tempdir().unwrap();
        let mut high_conn_args = clap_bare_args(dir2.path());
        high_conn_args.network_api.transport_quic = Some("prefer".to_string());
        high_conn_args.network_api.quic_data_percent = Some("100".to_string());
        high_conn_args.network_api.max_connections = Some(200);
        let high_conn_cfg = high_conn_args.build().await.unwrap();
        let desktop_conn_limit = high_conn_cfg.connection_limit().max;
        let mut high_node = NodeConfig::new(high_conn_cfg).await.unwrap();
        assert_eq!(high_node.max_number_conn, Some(desktop_conn_limit));
        high_node.is_gateway();
        assert_eq!(
            high_node.max_number_conn,
            Some(high_node.config().connection_limit().max)
        );
    }

    #[tokio::test]
    async fn cli_cidrs_override_file_config() {
        // CLI args take precedence over config file values.
        let temp_dir = tempfile::tempdir().unwrap();
        write_config_toml_with_ws_api(
            temp_dir.path(),
            &WebsocketApiConfig {
                allowed_source_cidrs: vec!["10.0.0.0/8".parse().unwrap()],
                allowed_hosts: vec!["file-host".to_string()],
                ..Default::default()
            },
        )
        .await;

        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            ws_api: WebsocketApiArgs {
                allowed_source_cidrs: Some(vec!["172.16.0.0/12".to_string()]),
                allowed_host: Some(vec!["cli-host".to_string()]),
                ..Default::default()
            },
            ..Default::default()
        };
        let cfg = args.build().await.unwrap();

        assert_eq!(cfg.ws_api.allowed_source_cidrs.len(), 1);
        assert_eq!(
            cfg.ws_api.allowed_source_cidrs[0],
            "172.16.0.0/12".parse::<ipnet::IpNet>().unwrap(),
            "CLI value must win over file config"
        );
        assert_eq!(
            cfg.ws_api.allowed_hosts,
            vec!["cli-host".to_string()],
            "CLI value must win over file config"
        );
    }

    #[tokio::test]
    async fn test_load_gateways_from_index() {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of!(request::method("GET"), request::path("/gateways")))
                .respond_with(status_code(200).body(
                    r#"
                    [[gateways]]
                    address = { hostname = "example.com" }
                    public_key = "/path/to/public_key.pem"
                    "#,
                )),
        );

        let url = server.url_str("/gateways");

        // Generate a valid X25519 public key in hex format
        let keypair = TransportKeypair::new();
        let key_hex = hex::encode(keypair.public().as_bytes());
        server.expect(
            Expectation::matching(request::path("/path/to/public_key.pem"))
                .respond_with(status_code(200).body(key_hex)),
        );

        let pub_keys_dir = tempfile::tempdir().unwrap();
        let gateways = load_gateways_from_index(&url, pub_keys_dir.path())
            .await
            .unwrap()
            .gateways;

        assert_eq!(gateways.gateways.len(), 1);
        assert_eq!(
            gateways.gateways[0].address,
            Address::Hostname("example.com".to_string())
        );
        assert_eq!(
            gateways.gateways[0].public_key_path,
            pub_keys_dir.path().join("public_key.pem")
        );
        assert!(pub_keys_dir.path().join("public_key.pem").exists());
    }

    /// One gateway whose key cannot be used must not poison the whole index:
    /// the others are still loaded (and so still replace the local cache).
    /// Before, a single 404 aborted `load_gateways_from_index`, and a newly
    /// added gateway whose key was not served yet kept every peer on its
    /// stale cache.
    #[tokio::test]
    async fn load_gateways_from_index_skips_a_bad_entry() {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of!(request::method("GET"), request::path("/gateways")))
                .times(1..)
                .respond_with(status_code(200).body(
                    r#"
                    [[gateways]]
                    address = { hostname = "missing-key.example.com" }
                    public_key = "/keys/missing.pub"

                    [[gateways]]
                    address = { hostname = "short-key.example.com" }
                    public_key = "/keys/short.pub"

                    [[gateways]]
                    address = { hostname = "good.example.com" }
                    public_key = "/keys/good.pub"

                    [[gateways]]
                    address = { hostname = "not-hex.example.com" }
                    public_key = "/keys/not_hex.pub"

                    [[gateways]]
                    address = { hostname = "no-key-field.example.com" }

                    [[gateways]]
                    address = { hostname = "good-two.example.com" }
                    public_key = "/keys/good_two.pub"
                    "#,
                )),
        );
        let good_hex = hex::encode(TransportKeypair::new().public().as_bytes());
        let good_two_hex = hex::encode(TransportKeypair::new().public().as_bytes());
        server.expect(
            Expectation::matching(request::path("/keys/missing.pub"))
                .times(1..)
                .respond_with(status_code(404)),
        );
        server.expect(
            Expectation::matching(request::path("/keys/short.pub"))
                .times(1..)
                .respond_with(status_code(200).body(hex::encode([1u8; 31]))),
        );
        server.expect(
            Expectation::matching(request::path("/keys/good.pub"))
                .times(1..)
                .respond_with(status_code(200).body(good_hex.clone())),
        );
        server.expect(
            Expectation::matching(request::path("/keys/not_hex.pub"))
                .times(1..)
                .respond_with(status_code(200).body("zz-not-hex")),
        );
        server.expect(
            Expectation::matching(request::path("/keys/good_two.pub"))
                .times(1..)
                .respond_with(status_code(200).body(good_two_hex.clone())),
        );

        let pub_keys_dir = tempfile::tempdir().unwrap();
        // A previously cached good key under a name that a bad key then reuses
        // must survive: a rejected body must not overwrite it.
        std::fs::write(pub_keys_dir.path().join("not_hex.pub"), &good_hex).unwrap();

        let gateways = load_gateways_from_index(&server.url_str("/gateways"), pub_keys_dir.path())
            .await
            .expect("one bad entry must not fail the whole index")
            .gateways;
        let hosts: Vec<_> = gateways
            .gateways
            .iter()
            .map(|gw| gw.address.clone())
            .collect();
        assert_eq!(
            hosts,
            vec![
                Address::Hostname("good.example.com".to_string()),
                // Served a bad body, but an earlier fetch left a valid key:
                // that one is reused.
                Address::Hostname("not-hex.example.com".to_string()),
                Address::Hostname("good-two.example.com".to_string()),
            ]
        );
        assert_eq!(
            std::fs::read_to_string(pub_keys_dir.path().join("not_hex.pub")).unwrap(),
            good_hex,
            "a rejected key body must not overwrite the cached key file"
        );
        // The usable keys were actually stored where the entries point.
        for (gw, expected) in gateways
            .gateways
            .iter()
            .zip([&good_hex, &good_hex, &good_two_hex])
        {
            assert_eq!(
                &std::fs::read_to_string(&gw.public_key_path).unwrap(),
                expected
            );
            assert_eq!(gw.public_key_path.parent().unwrap(), pub_keys_dir.path());
        }
        // Rejected bodies left nothing behind for the entries that had no cache.
        for name in ["missing.pub", "short.pub"] {
            assert!(!pub_keys_dir.path().join(name).exists(), "{name}");
        }
    }

    /// If every entry in the index is unusable the load yields no gateways
    /// (not an error), so `build()` falls back to the local cache and then the
    /// compiled-in list instead of starting with nothing.
    #[tokio::test]
    async fn load_gateways_from_index_all_bad_yields_empty() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/gateways"))
                .times(1..)
                .respond_with(status_code(200).body(
                    r#"
                    [[gateways]]
                    address = { hostname = "a.example.com" }
                    public_key = "/keys/a.pub"
                    "#,
                )),
        );
        server.expect(
            Expectation::matching(request::path("/keys/a.pub"))
                .times(1..)
                .respond_with(status_code(404)),
        );
        let pub_keys_dir = tempfile::tempdir().unwrap();
        let gateways = load_gateways_from_index(&server.url_str("/gateways"), pub_keys_dir.path())
            .await
            .unwrap()
            .gateways;
        assert!(gateways.gateways.is_empty());
    }

    fn toml_entry(host: &str, key: Option<&str>) -> String {
        let key = key
            .map(|k| format!("public_key = \"{k}\"\n"))
            .unwrap_or_default();
        format!("[[gateways]]\naddress = {{ hostname = \"{host}\" }}\n{key}\n")
    }

    /// The index parser drops a bad entry but never swallows a document-level
    /// failure into an empty list.
    #[test]
    fn parse_index_tolerating_bad_entries_only_tolerates_entries() {
        // Not TOML at all: error.
        assert!(parse_index_tolerating_bad_entries("this is [not toml", "idx").is_err());
        // Valid TOML without a `gateways` array: error.
        assert!(parse_index_tolerating_bad_entries("name = \"x\"\n", "idx").is_err());
        assert!(parse_index_tolerating_bad_entries("gateways = 5\n", "idx").is_err());
        // Empty document: no `gateways` array, so also an error.
        assert!(parse_index_tolerating_bad_entries("", "idx").is_err());

        // A non-table entry and a keyless one among good ones are dropped.
        let mixed = r#"
            gateways = [
                5,
                { address = { hostname = "a.example.com" }, public_key = "/k/a.pub" },
                { address = { hostname = "no-key.example.com" } },
                { address = { hostname = "b.example.com" }, public_key = "/k/b.pub" },
            ]
        "#;
        let parsed = parse_index_tolerating_bad_entries(mixed, "idx").unwrap();
        assert_eq!(
            parsed
                .gateways
                .iter()
                .map(|g| g.address.clone())
                .collect::<Vec<_>>(),
            vec![
                Address::Hostname("a.example.com".to_string()),
                Address::Hostname("b.example.com".to_string()),
            ]
        );

        // A fully valid index takes the strict path unchanged.
        let ok = format!(
            "{}{}",
            toml_entry("a.example.com", Some("/k/a.pub")),
            toml_entry("b.example.com", Some("/k/b.pub"))
        );
        assert_eq!(
            parse_index_tolerating_bad_entries(&ok, "idx")
                .unwrap()
                .gateways
                .len(),
            2
        );
        // Every entry bad: Ok(empty), the caller falls back to the cache.
        let none = toml_entry("a.example.com", None);
        assert!(
            parse_index_tolerating_bad_entries(&none, "idx")
                .unwrap()
                .gateways
                .is_empty()
        );
    }

    /// A partial index (a key that 404s or timed out this time) must not shrink
    /// the cache: build keeps the previously fetched key, and the saved
    /// `gateways.toml` still lists the gateway. A brand-new gateway whose key is
    /// not served yet is simply not added.
    #[tokio::test]
    async fn a_partial_index_does_not_shrink_the_gateway_cache() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();
        let args = || ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            // Not `ConfigArgs::default()`'s network_api: that one sets
            // skip_load_from_network, which would skip the index entirely.
            network_api: NetworkArgs::default(),
            ..Default::default()
        };
        let index_doc = ["a", "b", "c", "d"]
            .iter()
            .map(|n| toml_entry(&format!("{n}.example.com"), Some(&format!("/k/{n}.pub"))))
            .collect::<String>();
        let keys: Vec<String> = (0..3)
            .map(|_| hex::encode(TransportKeypair::new().public().as_bytes()))
            .collect();
        let host = |n: &str| Address::Hostname(format!("{n}.example.com"));

        // Boot 1: A, B, C are served; D does not exist yet.
        let server1 = Server::run();
        server1.expect(
            Expectation::matching(request::path("/idx"))
                .times(1..)
                .respond_with(status_code(200).body(index_doc.clone())),
        );
        for (n, key) in ["a", "b", "c"].iter().zip(&keys) {
            server1.expect(
                Expectation::matching(request::path(format!("/k/{n}.pub")))
                    .times(1..)
                    .respond_with(status_code(200).body(key.clone())),
            );
        }
        server1.expect(
            Expectation::matching(request::path("/k/d.pub"))
                .times(1..)
                .respond_with(status_code(404)),
        );
        let first = args()
            .build_with_gateways_index(&server1.url_str("/idx"))
            .await
            .unwrap();
        assert_eq!(
            first
                .gateways
                .iter()
                .map(|g| g.address.clone())
                .collect::<Vec<_>>(),
            vec![host("a"), host("b"), host("c")]
        );
        let cached_file = std::fs::read_to_string(config_dir.join("gateways.toml")).unwrap();
        let cached = parse_gateways_toml(&cached_file, "gateways.toml").unwrap();
        assert_eq!(cached.gateways.len(), 3);

        // Boot 2: C's key now 404s (and D's still does).
        let server2 = Server::run();
        server2.expect(
            Expectation::matching(request::path("/idx"))
                .times(1..)
                .respond_with(status_code(200).body(index_doc)),
        );
        for (n, key) in ["a", "b"].iter().zip(&keys) {
            server2.expect(
                Expectation::matching(request::path(format!("/k/{n}.pub")))
                    .times(1..)
                    .respond_with(status_code(200).body(key.clone())),
            );
        }
        for n in ["c", "d"] {
            server2.expect(
                Expectation::matching(request::path(format!("/k/{n}.pub")))
                    .times(1..)
                    .respond_with(status_code(404)),
            );
        }
        let second = args()
            .build_with_gateways_index(&server2.url_str("/idx"))
            .await
            .unwrap();
        assert_eq!(
            second
                .gateways
                .iter()
                .map(|g| g.address.clone())
                .collect::<Vec<_>>(),
            vec![host("a"), host("b"), host("c")],
            "C keeps its cached key; new, unserved D is not added"
        );
        let c = second
            .gateways
            .iter()
            .find(|g| g.address == host("c"))
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&c.public_key_path).unwrap(),
            keys[2]
        );
        let saved = std::fs::read_to_string(config_dir.join("gateways.toml")).unwrap();
        let saved = parse_gateways_toml(&saved, "gateways.toml").unwrap();
        assert!(
            saved.gateways.iter().any(|g| g.address == host("c")),
            "the saved cache must still list C"
        );
        // This is the set the "locally-cached gateways the remote index no
        // longer lists" warning is computed from: it must be empty.
        assert!(gateways_dropped_by_remote_replace(&cached.gateways, &second.gateways).is_empty());
    }

    /// If the cached key file is gone too, the cached ENTRY for that address is
    /// still carried into the replacement set instead of being dropped.
    #[test]
    fn unusable_index_entries_keep_their_cached_entry() {
        let gw = |host: &str, key: &str| GatewayConfig {
            address: Address::Hostname(host.to_string()),
            public_key_path: PathBuf::from(key),
            location: None,
            native: false,
        };
        let loaded = Gateways {
            gateways: vec![gw("a", "/local/a.pub")],
        };
        let unusable = [
            gw("c", "/k/c.pub"),
            gw("d", "/k/d.pub"),
            gw("a", "/k/a.pub"),
        ];
        let cache = [gw("a", "/old/a.pub"), gw("c", "/local/c.pub")];
        let out = keep_cached_entries_for_unusable(loaded, &unusable, &cache);
        let got: Vec<_> = out
            .gateways
            .iter()
            .map(|g| (g.address.clone(), g.public_key_path.clone()))
            .collect();
        assert_eq!(
            got,
            vec![
                (Address::Hostname("a".into()), PathBuf::from("/local/a.pub")),
                (Address::Hostname("c".into()), PathBuf::from("/local/c.pub")),
            ],
            "C is carried from the cache; D has no cache entry; A is already loaded"
        );

        // Nothing usable from the index: leave it empty so build() falls back to
        // the cache AND the compiled-in gateways as a whole.
        let out = keep_cached_entries_for_unusable(Gateways::default(), &unusable, &cache);
        assert!(out.gateways.is_empty());
    }

    /// A corrupt LOCAL `gateways.toml` still fails startup loudly (the decision
    /// in #6146); only per-entry problems from the index are tolerated.
    #[tokio::test]
    async fn a_corrupt_local_gateways_toml_still_fails_build() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();
        fs::write(config_dir.join("gateways.toml"), "this is [not toml").unwrap();
        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                skip_load_from_network: true,
                ..Default::default()
            },
            ..Default::default()
        };
        args.build()
            .await
            .expect_err("a corrupt local gateways.toml must fail startup");
    }

    #[test]
    fn test_gateways() {
        let gateways = Gateways {
            gateways: vec![
                GatewayConfig {
                    address: Address::HostAddress(
                        ([127, 0, 0, 1], default_network_api_port()).into(),
                    ),
                    public_key_path: PathBuf::from("path/to/key"),
                    location: None,
                    native: false,
                },
                GatewayConfig {
                    address: Address::Hostname("gw1.freenet.org".to_string()),
                    public_key_path: PathBuf::from("path/to/key"),
                    location: None,
                    native: false,
                },
            ],
        };

        let serialized = toml::to_string(&gateways).unwrap();
        let _: Gateways = toml::from_str(&serialized).unwrap();
    }

    // ---- Address deserialization: backward compat + new host/port form (#1388) ----

    /// Legacy single-string form, exactly as it appeared in the deployed
    /// `https://freenet.org/keys/gateways.toml` for years (retired 2026-08-29,
    /// replaced by role-based `gwN.freenet.org` names). MUST keep parsing —
    /// peers holding a cached copy of the old file still need it. Deliberately
    /// NOT updated to the new hostname: this pins the historical value real
    /// deployments actually used, not an arbitrary example.
    #[test]
    fn test_address_deser_legacy_hostname_string() {
        let toml_str = r#"
            [[gateways]]
            public_key = "keys/public.vega.gw.pem"
            [gateways.address]
            hostname = "vega.locut.us:31337"
        "#;
        let gateways: Gateways = toml::from_str(toml_str).unwrap();
        assert_eq!(gateways.gateways.len(), 1);
        assert_eq!(
            gateways.gateways[0].address,
            Address::Hostname("vega.locut.us:31337".to_string())
        );
    }

    /// Legacy single-string form without a port still parses (port is resolved
    /// later by `parse_socket_addr`, which now defaults to 31337). Same
    /// historical-value reasoning as the sibling test above: left as the real
    /// pre-2026-08-29 deployed hostname on purpose.
    #[test]
    fn test_address_deser_legacy_hostname_string_no_port() {
        let toml_str = r#"
            [[gateways]]
            public_key = "keys/public.vega.gw.pem"
            [gateways.address]
            hostname = "vega.locut.us"
        "#;
        let gateways: Gateways = toml::from_str(toml_str).unwrap();
        assert_eq!(
            gateways.gateways[0].address,
            Address::Hostname("vega.locut.us".to_string())
        );
    }

    /// Legacy fully-resolved socket-address form. MUST keep parsing.
    #[test]
    fn test_address_deser_legacy_host_address() {
        let toml_str = r#"
            [[gateways]]
            public_key = "keys/k.pem"
            [gateways.address]
            host_address = "203.0.113.1:31337"
        "#;
        let gateways: Gateways = toml::from_str(toml_str).unwrap();
        assert_eq!(
            gateways.gateways[0].address,
            Address::HostAddress("203.0.113.1:31337".parse().unwrap())
        );
    }

    /// New form with explicit host and port.
    #[test]
    fn test_address_deser_new_host_port() {
        let toml_str = r#"
            [[gateways]]
            public_key = "keys/public.vega.gw.pem"
            [gateways.address]
            host = "gw1.freenet.org"
            port = 31337
        "#;
        let gateways: Gateways = toml::from_str(toml_str).unwrap();
        assert_eq!(
            gateways.gateways[0].address,
            Address::Host {
                host: "gw1.freenet.org".to_string(),
                port: 31337
            }
        );
    }

    /// New form with host and a non-default explicit port.
    #[test]
    fn test_address_deser_new_host_explicit_nondefault_port() {
        let toml_str = r#"
            [[gateways]]
            public_key = "keys/k.pem"
            [gateways.address]
            host = "example.com"
            port = 12345
        "#;
        let gateways: Gateways = toml::from_str(toml_str).unwrap();
        assert_eq!(
            gateways.gateways[0].address,
            Address::Host {
                host: "example.com".to_string(),
                port: 12345
            }
        );
    }

    /// New form with host but NO port: must default to 31337, not a random port.
    #[test]
    fn test_address_deser_new_host_default_port() {
        let toml_str = r#"
            [[gateways]]
            public_key = "keys/public.vega.gw.pem"
            [gateways.address]
            host = "gw1.freenet.org"
        "#;
        let gateways: Gateways = toml::from_str(toml_str).unwrap();
        assert_eq!(
            gateways.gateways[0].address,
            Address::Host {
                host: "gw1.freenet.org".to_string(),
                port: DEFAULT_GATEWAY_PORT
            }
        );
        assert_eq!(DEFAULT_GATEWAY_PORT, 31337);
    }

    /// `port` without `host` is rejected (it would silently be lost otherwise).
    #[test]
    fn test_address_deser_port_without_host_is_error() {
        let toml_str = r#"
            [[gateways]]
            public_key = "keys/k.pem"
            [gateways.address]
            hostname = "example.com:80"
            port = 31337
        "#;
        assert!(toml::from_str::<Gateways>(toml_str).is_err());
    }

    /// An address table with none of the recognized keys is rejected.
    #[test]
    fn test_address_deser_empty_is_error() {
        let toml_str = r#"
            [[gateways]]
            public_key = "keys/k.pem"
            [gateways.address]
        "#;
        assert!(toml::from_str::<Gateways>(toml_str).is_err());
    }

    /// Specifying more than one address form at once is rejected.
    #[test]
    fn test_address_deser_conflicting_forms_is_error() {
        let toml_str = r#"
            [[gateways]]
            public_key = "keys/k.pem"
            [gateways.address]
            host = "example.com"
            hostname = "example.com:31337"
        "#;
        assert!(toml::from_str::<Gateways>(toml_str).is_err());
    }

    /// The new `Host` variant round-trips through serialize -> deserialize.
    #[test]
    fn test_address_host_variant_roundtrip() {
        let gateways = Gateways {
            gateways: vec![GatewayConfig {
                address: Address::Host {
                    host: "gw1.freenet.org".to_string(),
                    port: 31337,
                },
                public_key_path: PathBuf::from("keys/k.pem"),
                location: None,
                native: false,
            }],
        };
        let serialized = toml::to_string(&gateways).unwrap();
        // The `Host` variant must serialize as a FLAT table (host/port as
        // sibling keys), matching the new wire form in the issue — not nested
        // under a `[gateways.address.host]` sub-table (the derived enum form).
        assert!(
            serialized.contains("host = \"gw1.freenet.org\"")
                && serialized.contains("port = 31337"),
            "unexpected serialized form:\n{serialized}"
        );
        assert!(
            !serialized.contains("[gateways.address.host]"),
            "Host variant must not nest under its own sub-table:\n{serialized}"
        );
        let deserialized: Gateways = toml::from_str(&serialized).unwrap();
        assert_eq!(
            deserialized.gateways[0].address,
            gateways.gateways[0].address
        );
    }

    /// Pin the legacy serialized wire forms so a future refactor can't silently
    /// change what we write to `gateways.toml` (old binaries must keep reading
    /// files this build writes).
    #[test]
    fn test_address_legacy_variants_serialize_unchanged() {
        let hostname = Gateways {
            gateways: vec![GatewayConfig {
                address: Address::Hostname("gw1.freenet.org:31337".to_string()),
                public_key_path: PathBuf::from("keys/k.pem"),
                location: None,
                native: false,
            }],
        };
        let s = toml::to_string(&hostname).unwrap();
        assert!(
            s.contains("hostname = \"gw1.freenet.org:31337\""),
            "legacy hostname form changed:\n{s}"
        );

        let host_addr = Gateways {
            gateways: vec![GatewayConfig {
                address: Address::HostAddress("203.0.113.1:31337".parse().unwrap()),
                public_key_path: PathBuf::from("keys/k.pem"),
                location: None,
                native: false,
            }],
        };
        let s = toml::to_string(&host_addr).unwrap();
        assert!(
            s.contains("host_address = \"203.0.113.1:31337\""),
            "legacy host_address form changed:\n{s}"
        );
    }

    #[tokio::test]
    #[ignore = "Requires gateway keys to be updated to X25519 format (issue #2531)"]
    async fn test_remote_freenet_gateways() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let gateways = load_gateways_from_index(FREENET_GATEWAYS_INDEX, tmp_dir.path())
            .await
            .unwrap()
            .gateways;
        assert!(!gateways.gateways.is_empty());

        for gw in gateways.gateways {
            assert!(gw.public_key_path.exists());
            // Validate the public key is in hex format (32 bytes = 64 hex chars)
            let key_contents = std::fs::read_to_string(&gw.public_key_path).unwrap();
            let key_bytes =
                hex::decode(key_contents.trim()).expect("Gateway public key should be valid hex");
            assert_eq!(
                key_bytes.len(),
                32,
                "Gateway public key should be 32 bytes (X25519)"
            );
            let socket = NodeConfig::parse_socket_addr(&gw.address).await.unwrap();
            // Don't test for specific port since it's randomly assigned
            assert!(socket.port() > 1024); // Ensure we're using unprivileged ports
        }
    }

    #[test]
    fn test_streaming_config_defaults_via_serde() {
        let minimal_config = r#"
            network-address = "127.0.0.1"
            network-port = 8080
        "#;
        let network_api: NetworkApiConfig = toml::from_str(minimal_config).unwrap();
        assert_eq!(
            network_api.streaming_threshold,
            64 * 1024,
            "Default streaming threshold should be 64KB"
        );
    }

    #[test]
    fn test_streaming_config_serde() {
        let config_str = r#"
            network-address = "127.0.0.1"
            network-port = 8080
            streaming-threshold = 131072
        "#;

        let config: NetworkApiConfig = toml::from_str(config_str).unwrap();
        assert_eq!(config.streaming_threshold, 128 * 1024);

        let serialized = toml::to_string(&config).unwrap();
        assert!(serialized.contains("streaming-threshold = 131072"));
    }

    #[test]
    fn test_network_args_streaming_defaults() {
        let args = NetworkArgs::default();
        assert!(
            args.streaming_threshold.is_none(),
            "NetworkArgs.streaming_threshold should be None by default"
        );
    }

    #[test]
    fn test_congestion_control_config_defaults() {
        // Verify default congestion control is fixedrate
        let config_str = r#"
            network-address = "127.0.0.1"
            network-port = 8080
        "#;
        let network_api: NetworkApiConfig = toml::from_str(config_str).unwrap();
        assert_eq!(
            network_api.congestion_control, "fixedrate",
            "Default congestion control should be fixedrate"
        );
        assert!(
            network_api.bbr_startup_rate.is_none(),
            "Default BBR startup rate should be None"
        );

        // Build the congestion config and verify the algorithm
        let cc_config = network_api.build_congestion_config();
        assert_eq!(cc_config.algorithm, CongestionControlAlgorithm::FixedRate);
    }

    #[test]
    fn test_congestion_control_config_bbr() {
        // Test BBR configuration with custom startup rate
        let config_str = r#"
            network-address = "127.0.0.1"
            network-port = 8080
            congestion-control = "bbr"
            bbr-startup-rate = 10000000
        "#;

        let config: NetworkApiConfig = toml::from_str(config_str).unwrap();
        assert_eq!(config.congestion_control, "bbr");
        assert_eq!(config.bbr_startup_rate, Some(10_000_000));

        // Build the congestion config and verify BBR with custom startup rate
        let cc_config = config.build_congestion_config();
        assert_eq!(cc_config.algorithm, CongestionControlAlgorithm::Bbr);
    }

    #[test]
    fn test_congestion_control_config_ledbat() {
        // Test LEDBAT configuration
        let config_str = r#"
            network-address = "127.0.0.1"
            network-port = 8080
            congestion-control = "ledbat"
        "#;

        let config: NetworkApiConfig = toml::from_str(config_str).unwrap();
        assert_eq!(config.congestion_control, "ledbat");

        let cc_config = config.build_congestion_config();
        assert_eq!(cc_config.algorithm, CongestionControlAlgorithm::Ledbat);
    }

    #[test]
    fn test_congestion_control_config_serde_roundtrip() {
        // Test serialization/deserialization of congestion control config
        let config_str = r#"
            network-address = "127.0.0.1"
            network-port = 8080
            congestion-control = "bbr"
            bbr-startup-rate = 5000000
        "#;

        let config: NetworkApiConfig = toml::from_str(config_str).unwrap();

        // Round-trip test
        let serialized = toml::to_string(&config).unwrap();
        assert!(serialized.contains("congestion-control = \"bbr\""));
        assert!(serialized.contains("bbr-startup-rate = 5000000"));

        // Deserialize again and verify
        let config2: NetworkApiConfig = toml::from_str(&serialized).unwrap();
        assert_eq!(config2.congestion_control, "bbr");
        assert_eq!(config2.bbr_startup_rate, Some(5_000_000));
    }

    /// Draws inside `with_side_stream` repeat for one seed and stream,
    /// differ between streams, and leave the main stream exactly where it
    /// was, whether or not the main stream had drawn yet.
    #[test]
    fn side_stream_draws_repeat_and_leave_the_main_stream_alone() {
        let draw = || GlobalRng::with_rng(|rng| rng.next_u64());
        let run = |stream: u64, draw_first: bool| {
            let _guard = GlobalRng::seed_guard(0x5940);
            let before = draw_first.then(draw);
            let side = GlobalRng::with_side_stream(stream, || (draw(), draw()));
            (before, side, draw())
        };
        let main_untouched = {
            let _guard = GlobalRng::seed_guard(0x5940);
            draw()
        };
        let (_, side_a, main_a) = run(1, false);
        let (_, side_a_again, _) = run(1, false);
        let (_, side_b, _) = run(2, false);
        assert_eq!(main_a, main_untouched, "the main stream did not move");
        assert_eq!(side_a, side_a_again, "a side stream repeats");
        assert_ne!(side_a, side_b, "streams differ");
        let (_, side_zero, _) = run(0, false);
        let main_pair = {
            let _guard = GlobalRng::seed_guard(0x5940);
            (draw(), draw())
        };
        assert_ne!(side_zero, main_pair, "stream 0 is not the main stream");
        let (first, _, second) = run(1, true);
        let expected = {
            let _guard = GlobalRng::seed_guard(0x5940);
            (draw(), draw())
        };
        assert_eq!((first.unwrap(), second), expected, "resumes mid-stream");
    }

    #[test]
    fn test_set_seed_pins_thread_index_to_zero() {
        GlobalRng::clear_seed();

        GlobalRng::set_seed(0xDEAD_BEEF);
        assert_eq!(GlobalRng::thread_index(), 0);

        // Same seed produces same RNG output
        let val1 = GlobalRng::random_u64();
        GlobalRng::set_seed(0xDEAD_BEEF);
        let val2 = GlobalRng::random_u64();
        assert_eq!(val1, val2);

        GlobalRng::clear_seed();
    }

    #[tokio::test]
    async fn test_config_build_with_gateway_flag() {
        let keypair = TransportKeypair::new();
        let key_hex = hex::encode(keypair.public().as_bytes());
        let temp_dir = tempfile::tempdir().unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            network_api: NetworkArgs {
                gateway: Some(vec![format!("192.168.1.1:31337,{key_hex}")]),
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args.build().await.unwrap();
        // Local mode skips gateway loading, but --gateway should still be added
        assert_eq!(cfg.gateways.len(), 1);
        assert_eq!(
            cfg.gateways[0].address,
            Address::HostAddress("192.168.1.1:31337".parse().unwrap())
        );
    }

    #[test]
    fn test_parse_gateway_valid() {
        let keypair = TransportKeypair::new();
        let key_hex = hex::encode(keypair.public().as_bytes());
        let input = format!("192.168.1.1:31337,{key_hex}");
        let tmp_dir = tempfile::tempdir().unwrap();

        let gw = parse_gateway(&input, tmp_dir.path()).unwrap();

        assert_eq!(
            gw.address,
            Address::HostAddress("192.168.1.1:31337".parse().unwrap())
        );
        assert!(gw.public_key_path.exists());
        let saved_key = std::fs::read_to_string(&gw.public_key_path).unwrap();
        assert_eq!(saved_key, key_hex);
        assert_eq!(gw.location, None);
    }

    #[test]
    fn test_parse_gateway_invalid_format() {
        let tmp_dir = tempfile::tempdir().unwrap();

        // Missing comma
        assert!(parse_gateway("192.168.1.1:31337", tmp_dir.path()).is_err());

        // Invalid hex
        assert!(parse_gateway("192.168.1.1:31337,not_hex_at_all!", tmp_dir.path()).is_err());

        // Wrong key length (16 bytes instead of 32)
        let short_hex = "ab".repeat(16);
        assert!(parse_gateway(&format!("192.168.1.1:31337,{short_hex}"), tmp_dir.path()).is_err());

        // Invalid socket addr
        let key_hex = "ab".repeat(32);
        assert!(parse_gateway(&format!("not_an_addr,{key_hex}"), tmp_dir.path()).is_err());
    }

    /// A `--gateway` key may be given in base58 as well as hex. The key file
    /// the node writes stays hex, so the immediately-previous release (which
    /// crash-loop rollback can reinstall, and which only reads hex) can still
    /// load it.
    #[test]
    fn parse_gateway_accepts_base58_key_and_writes_hex() {
        let keypair = TransportKeypair::new();
        let key_b58 = bs58::encode(keypair.public().as_bytes()).into_string();
        let tmp_dir = tempfile::tempdir().unwrap();

        let gw = parse_gateway(&format!("192.168.1.1:31337,{key_b58}"), tmp_dir.path())
            .expect("a base58 gateway key must be accepted");

        let saved_key = std::fs::read_to_string(&gw.public_key_path).unwrap();
        assert_eq!(saved_key, hex::encode(keypair.public().as_bytes()));
    }

    /// Base58 that decodes to anything but 32 bytes is refused with the
    /// decoded length, on both sides of 32.
    #[test]
    fn parse_gateway_rejects_base58_key_of_wrong_length() {
        let tmp_dir = tempfile::tempdir().unwrap();
        // 32 zero bytes then 0xff is 34 base58 characters, inside the
        // 44-character bound that a plain 33-byte value would exceed.
        let thirty_three = [[0u8; 32].as_slice(), &[0xff]].concat();
        for (len, bytes) in [(31usize, vec![7u8; 31]), (33, thirty_three)] {
            let key_b58 = bs58::encode(bytes).into_string();
            let err = parse_gateway(&format!("192.168.1.1:31337,{key_b58}"), tmp_dir.path())
                .expect_err("a key that is not 32 bytes must be refused");
            assert!(
                format!("{err}").contains(&format!("length {len}")),
                "{len} bytes: {err}"
            );
        }
        assert!(parse_gateway("192.168.1.1:31337,", tmp_dir.path()).is_err());
    }

    /// The cached index key check accepts a base58 file as well as a hex one
    /// an older release wrote (trailing newline, uppercase), and still refuses
    /// a key of the wrong length in either encoding.
    #[test]
    fn cached_gateway_key_accepts_base58_and_legacy_hex() {
        let dir = tempfile::tempdir().unwrap();
        let key = TransportKeypair::new();
        let key_bytes = key.public().as_bytes();
        let files = [
            ("hex.pub", format!("{}\n", hex::encode(key_bytes)), true),
            ("upper.pub", hex::encode_upper(key_bytes), true),
            ("b58.pub", bs58::encode(key_bytes).into_string(), true),
            (
                "short_b58.pub",
                bs58::encode([7u8; 31]).into_string(),
                false,
            ),
            ("short_hex.pub", hex::encode([7u8; 31]), false),
            ("garbage.pub", "zz-not-a-key".to_string(), false),
        ];
        for (name, content, usable) in files {
            std::fs::write(dir.path().join(name), content).unwrap();
            let gateway = GatewayConfig {
                address: Address::Hostname("gw.example.com".to_string()),
                public_key_path: PathBuf::from(format!("/keys/{name}")),
                location: None,
                native: false,
            };
            assert_eq!(
                cached_gateway_key(&gateway, dir.path()),
                usable.then(|| dir.path().join(name)),
                "{name}"
            );
        }
    }

    /// An index that serves a base58 key is usable, and the copy cached
    /// locally is hex so a rolled-back release can still read the cache.
    #[tokio::test]
    async fn load_gateways_from_index_accepts_base58_key_and_caches_hex() {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of!(request::method("GET"), request::path("/gateways")))
                .respond_with(status_code(200).body(
                    r#"
                    [[gateways]]
                    address = { hostname = "example.com" }
                    public_key = "/keys/gw.pub"
                    "#,
                )),
        );
        let keypair = TransportKeypair::new();
        let key_b58 = bs58::encode(keypair.public().as_bytes()).into_string();
        server.expect(
            Expectation::matching(request::path("/keys/gw.pub"))
                .respond_with(status_code(200).body(format!("{key_b58}\n"))),
        );

        let pub_keys_dir = tempfile::tempdir().unwrap();
        let gateways = load_gateways_from_index(&server.url_str("/gateways"), pub_keys_dir.path())
            .await
            .unwrap()
            .gateways;

        assert_eq!(gateways.gateways.len(), 1, "the base58 key must be usable");
        let cached = std::fs::read_to_string(pub_keys_dir.path().join("gw.pub")).unwrap();
        assert_eq!(cached, hex::encode(keypair.public().as_bytes()));
    }

    /// A compiled-in fallback entry may carry a base58 key; the key file it
    /// produces is hex for the same rollback reason as above.
    #[test]
    fn compiled_fallback_gateway_accepts_base58_key_and_writes_hex() {
        let keypair = TransportKeypair::new();
        let key_b58 = bs58::encode(keypair.public().as_bytes()).into_string();
        let dir = tempfile::tempdir().unwrap();

        let gateways =
            compiled_fallback_gateways(&[("gw9.example.org:31337", key_b58.as_str())], dir.path());

        assert_eq!(gateways.gateways.len(), 1, "the base58 entry must be kept");
        assert_eq!(
            std::fs::read_to_string(&gateways.gateways[0].public_key_path).unwrap(),
            hex::encode(keypair.public().as_bytes())
        );
    }

    /// Tests `merge_and_deduplicate` using the production call order from `build()`:
    /// CLI gateways are `self`, file-loaded are `other`. On address collision, CLI wins.
    #[test]
    fn test_gateway_deduplication() {
        let keypair = TransportKeypair::new();
        let key_hex = hex::encode(keypair.public().as_bytes());
        let tmp_dir = tempfile::tempdir().unwrap();

        let addr: SocketAddr = "10.0.0.1:31337".parse().unwrap();

        // File-loaded gateway with same address (stale key)
        let file_loaded = Gateways {
            gateways: vec![GatewayConfig {
                address: Address::HostAddress(addr),
                public_key_path: PathBuf::from("old/key/path"),
                location: None,
                native: false,
            }],
        };

        // CLI gateway with same address (fresh key)
        let gw = parse_gateway(&format!("{addr},{key_hex}"), tmp_dir.path()).unwrap();
        let cli_key_path = gw.public_key_path.clone();
        let mut cli = Gateways { gateways: vec![gw] };

        // Production order: cli_gateways.merge_and_deduplicate(file_loaded)
        cli.merge_and_deduplicate(file_loaded);
        // Should deduplicate by address — only one entry
        assert_eq!(cli.gateways.len(), 1);
        // CLI entry wins (self takes precedence)
        assert_eq!(cli.gateways[0].public_key_path, cli_key_path);
    }

    #[tokio::test]
    async fn test_config_build_network_mode_gateway_only() {
        // Simulates the censorship/CGNAT scenario: no gateways file, no remote index,
        // only --gateway. This must not fail with "Cannot initialize node
        // without gateways".
        let keypair = TransportKeypair::new();
        let key_hex = hex::encode(keypair.public().as_bytes());
        let temp_dir = tempfile::tempdir().unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            network_api: NetworkArgs {
                gateway: Some(vec![format!("203.0.113.1:31337,{key_hex}")]),
                skip_load_from_network: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args.build().await.unwrap();
        assert_eq!(cfg.gateways.len(), 1);
        assert_eq!(
            cfg.gateways[0].address,
            Address::HostAddress("203.0.113.1:31337".parse().unwrap())
        );
    }

    #[tokio::test]
    async fn test_config_build_multiple_gateways() {
        let kp1 = TransportKeypair::new();
        let kp2 = TransportKeypair::new();
        let kp3 = TransportKeypair::new();
        let hex1 = hex::encode(kp1.public().as_bytes());
        let hex2 = hex::encode(kp2.public().as_bytes());
        let hex3 = hex::encode(kp3.public().as_bytes());
        let temp_dir = tempfile::tempdir().unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            network_api: NetworkArgs {
                gateway: Some(vec![
                    format!("10.0.0.1:31337,{hex1}"),
                    format!("10.0.0.2:31337,{hex2}"),
                    format!("10.0.0.3:31337,{hex3}"),
                ]),
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args.build().await.unwrap();
        assert_eq!(cfg.gateways.len(), 3);

        let addrs: Vec<_> = cfg.gateways.iter().map(|g| g.address.clone()).collect();
        assert!(addrs.contains(&Address::HostAddress("10.0.0.1:31337".parse().unwrap())));
        assert!(addrs.contains(&Address::HostAddress("10.0.0.2:31337".parse().unwrap())));
        assert!(addrs.contains(&Address::HostAddress("10.0.0.3:31337".parse().unwrap())));
    }

    /// Mirrors the production call order in `build()`: CLI gateways are `self`, file-loaded
    /// gateways are `other`. This ensures CLI-provided keys win over stale file entries.
    #[tokio::test]
    async fn test_gateway_overrides_file_loaded() {
        // When a user explicitly provides --gateway for an address that
        // also exists in the file-loaded gateways, the CLI entry should win.
        let keypair = TransportKeypair::new();
        let key_hex = hex::encode(keypair.public().as_bytes());
        let tmp_dir = tempfile::tempdir().unwrap();

        let addr: SocketAddr = "10.0.0.1:31337".parse().unwrap();

        // Simulate: file-loaded gateways have this address with old key
        let mut file_gateways = Gateways {
            gateways: vec![GatewayConfig {
                address: Address::HostAddress(addr),
                public_key_path: PathBuf::from("old/stale/key.pub"),
                location: None,
                native: false,
            }],
        };

        // User provides fresh key via CLI
        let gw = parse_gateway(&format!("{addr},{key_hex}"), tmp_dir.path()).unwrap();
        let cli_key_path = gw.public_key_path.clone();
        let mut cli_gateways = Gateways { gateways: vec![gw] };

        // CLI gateways go first so they win deduplication
        cli_gateways.merge_and_deduplicate(file_gateways);
        file_gateways = cli_gateways;

        assert_eq!(file_gateways.gateways.len(), 1);
        // The CLI-provided key path should win, not the stale file one
        assert_eq!(file_gateways.gateways[0].public_key_path, cli_key_path);
    }

    #[tokio::test]
    async fn test_config_build_network_mode_empty_gateway() {
        // An empty vec in --gateway should NOT bypass the "no gateways" error.
        let temp_dir = tempfile::tempdir().unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            network_api: NetworkArgs {
                gateway: Some(vec![]),
                skip_load_from_network: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let err = args.build().await.unwrap_err();
        assert!(
            err.to_string()
                .contains("Cannot initialize node without gateways"),
            "Expected 'Cannot initialize node without gateways', got: {err}"
        );
    }

    /// Serve an empty gateway index from a local mock server. Used to drive the
    /// remote-fetch path (i.e. `--skip-load-from-network` is NOT set) into the
    /// file-load fallback branch deterministically, without reaching out to the
    /// real `freenet.org` index (which would be slow and flaky in CI).
    fn empty_gateways_index_server() -> (Server, String) {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method("GET"))
                .times(..)
                .respond_with(status_code(200).body("")),
        );
        let url = server.url_str("/gateways.toml");
        (server, url)
    }

    /// Regression test for #4268: an isolated gateway — remote index
    /// unreachable/empty, no on-disk `gateways.toml`, and no
    /// `--gateway`/`--gateways` — must still be allowed to start with an empty
    /// bootstrap list. Before the #4268 fix, the file-load fallback branch
    /// guarded on `peer_id.is_none()` and wrongly rejected such a gateway with
    /// "Cannot initialize node without gateways". This is the file-load
    /// analogue of the `--skip-load-from-network` guard fixed in PR #4264.
    ///
    /// The gateway is configured with both `--public-network-address` and
    /// `--public-network-port` (required for gateways since #4324), so it has a
    /// valid `peer_id`. This test pins the *bootstrap* behavior, independent of
    /// identity derivation.
    ///
    /// Note: `skip_load_from_network` is intentionally NOT set here — that flag
    /// would route an `is_gateway` node through the earlier
    /// `skip_load && is_gateway` branch and never reach the file-load guard
    /// this test exercises.
    #[tokio::test]
    async fn test_file_load_branch_isolated_gateway_succeeds() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();
        // No gateways.toml is written: the config_dir is empty, so File::open
        // fails and we hit the guard under test.
        assert!(!config_dir.join("gateways.toml").exists());

        let (_server, index_url) = empty_gateways_index_server();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                is_gateway: true,
                public_address: Some("203.0.113.10".parse().unwrap()),
                public_port: Some(31337),
                network_port: Some(31337),
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args
            .build_with_gateways_index(&index_url)
            .await
            .expect("isolated gateway with no bootstrap gateways must be allowed to start");

        assert!(cfg.is_gateway);
        assert!(
            cfg.gateways.is_empty(),
            "isolated gateway should start with no bootstrap gateways, got {:?}",
            cfg.gateways
        );
        assert!(
            cfg.peer_id.is_some(),
            "expected peer_id to be derived from public address + port"
        );
    }

    /// Regression test for #4324: a gateway started with
    /// `--is-gateway --public-network-address X --network-port Y` but NO
    /// `--public-network-port` must be rejected at config-build time.
    ///
    /// Such a gateway would otherwise derive `peer_id == None` (peer_id =
    /// `public_address.zip(public_port)`) → `own_addr == None` → no ring
    /// location. Unlike a NAT'd peer, a gateway has no upstream to learn or
    /// correct its address later, so it would stay degraded permanently. The
    /// agreed fix (maintainer consensus on the issue) is to fail fast and
    /// require the public port explicitly, rather than silently falling back
    /// to the local bind port.
    #[tokio::test]
    async fn test_gateway_without_public_port_is_rejected() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();

        let (_server, index_url) = empty_gateways_index_server();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                is_gateway: true,
                // network_port set but no public_port: it no longer substitutes
                // for the public port, so this must be rejected.
                public_address: Some("203.0.113.10".parse().unwrap()),
                network_port: Some(31337),
                public_port: None,
                ..Default::default()
            },
            ..Default::default()
        };

        let err = args
            .build_with_gateways_index(&index_url)
            .await
            .expect_err("gateway without --public-network-port must be rejected");
        assert!(
            err.to_string().contains("public network port"),
            "expected error to mention the missing public network port, got: {err}"
        );
    }

    /// Companion to #4268: the widened guard must NOT let a *non-gateway* peer
    /// start with no bootstrap gateways. A regular peer with `peer_id == None`,
    /// an empty config_dir, an empty remote index, and no `--gateway` entries
    /// has nothing to connect to and must still be rejected with "Cannot
    /// initialize node without gateways". This pins that the fix only relaxes
    /// the guard for gateways, not for peers.
    #[tokio::test]
    async fn test_file_load_branch_non_gateway_without_gateways_is_rejected() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();
        assert!(!config_dir.join("gateways.toml").exists());

        let (_server, index_url) = empty_gateways_index_server();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                is_gateway: false,
                // No public_port -> peer_id == None, mirroring the gateway case,
                // but as a non-gateway this peer genuinely cannot bootstrap.
                ..Default::default()
            },
            ..Default::default()
        };

        let err = args
            .build_with_gateways_index(&index_url)
            .await
            .expect_err("non-gateway peer without any gateways must be rejected");
        assert!(
            err.to_string()
                .contains("Cannot initialize node without gateways"),
            "Expected 'Cannot initialize node without gateways', got: {err}"
        );
    }

    /// Pin for #4268: the guard must keep its original `peer_id.is_none()`
    /// condition so a non-gateway peer that DOES have a public identity
    /// (`--public-network-address` + `--public-network-port`, hence
    /// `peer_id == Some`) is still allowed to initialize as a disjoint
    /// bootstrap node when no gateways are available. The first draft of the
    /// #4268 fix gated solely on `!is_gateway`, which would have wrongly
    /// rejected this previously-supported startup path; this test locks it in.
    #[tokio::test]
    async fn test_file_load_branch_public_non_gateway_bootstraps_disjoint() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();
        assert!(!config_dir.join("gateways.toml").exists());

        let (_server, index_url) = empty_gateways_index_server();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                is_gateway: false,
                // Public identity set -> peer_id == Some, so the node may start
                // disjoint even though no gateways are available.
                public_address: Some("198.51.100.7".parse().unwrap()),
                public_port: Some(31337),
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args
            .build_with_gateways_index(&index_url)
            .await
            .expect("public non-gateway peer must be allowed to bootstrap disjoint");
        assert!(!cfg.is_gateway);
        assert!(
            cfg.gateways.is_empty(),
            "disjoint peer should start with no gateways, got {:?}",
            cfg.gateways
        );
    }

    // ---- #5552: an empty gateways.toml does not isolate a node ----

    /// Build `args` with the index unreachable and `fallback` as the compiled-in
    /// list, capturing everything logged while it builds.
    async fn build_capturing(args: ConfigArgs, fallback: &[(&str, &str)]) -> (Config, Vec<String>) {
        let (logs, guard) = crate::util::test_log_capture::install();
        let cfg = args
            .build_with_gateway_sources("http://127.0.0.1:9/unused", fallback)
            .await
            .unwrap();
        drop(guard);
        let captured = logs.lock().unwrap().clone();
        (cfg, captured)
    }

    /// Everything `Config::log_ignored_empty_gateways_file` logs.
    fn replay_ignored_empty_gateways_file(cfg: &Config) -> Vec<String> {
        let (logs, guard) = crate::util::test_log_capture::install();
        cfg.log_ignored_empty_gateways_file();
        drop(guard);
        logs.lock().unwrap().clone()
    }

    /// The replayed warning: a WARN that says the file is overwritten and names
    /// both supported ways to isolate a node.
    fn is_empty_list_warning(line: &str) -> bool {
        line.starts_with("WARN")
            && line.contains("empty list")
            && line.contains("overwritten")
            && line.contains("--skip-load-from-network")
            && line.contains("freenet local")
    }

    /// A known event `build()` always emits, so a dead capture cannot make a
    /// "nothing was recorded" test pass.
    fn build_capture_is_live(logs: &[String]) -> bool {
        logs.iter().any(|l| l.contains("Persisting configuration"))
    }

    fn one_fallback(key: &str) -> [(&str, &str); 1] {
        [("gw-b.example:31338", key)]
    }

    /// The #5552 trap: `gateways = []` without `--skip-load-from-network` looks
    /// like isolation but the node still joins the network. `build()` runs
    /// before the logger exists, so it records the fact; the replay method
    /// reports it. The node keeps using the same gateways.
    #[tokio::test]
    async fn empty_gateways_file_is_recorded_and_replayed_as_a_warning() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("gateways.toml");
        fs::write(&file, "gateways = []\n").unwrap();
        let key = random_key_hex();

        let (cfg, build_logs) =
            build_capturing(plain_peer_args(dir.path()), &one_fallback(&key)).await;

        assert_eq!(
            cfg.network_api.ignored_empty_gateways_file,
            Some(file.clone())
        );
        // `build()` itself stays silent about it: its logger is not installed
        // in production, so the replay is the only report.
        assert!(
            !build_logs.iter().any(|l| is_empty_list_warning(l)),
            "build() must record, not log: {build_logs:?}"
        );
        let replay = replay_ignored_empty_gateways_file(&cfg);
        assert!(
            replay.iter().any(|l| is_empty_list_warning(l)),
            "captured: {replay:?}"
        );
        // Which gateways the node uses is unchanged: the fallback still applies
        // and, being non-empty, overwrites the file as before.
        assert_eq!(cfg.gateways.len(), 1);
        let written = fs::read_to_string(&file).unwrap();
        assert!(written.contains("gw-b.example:31338"), "{written}");
    }

    /// With the index reachable, `gateways = []` is replaced by the index's
    /// list, the file is overwritten, and the warning is recorded.
    #[tokio::test]
    async fn empty_gateways_file_is_replaced_by_a_reachable_index() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("gateways.toml");
        fs::write(&file, "gateways = []\n").unwrap();

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of!(request::method("GET"), request::path("/gateways")))
                .respond_with(status_code(200).body(
                    r#"
                    [[gateways]]
                    address = { hostname = "example.com" }
                    public_key = "/path/to/public_key.pem"
                    "#,
                )),
        );
        server.expect(
            Expectation::matching(request::path("/path/to/public_key.pem"))
                .respond_with(status_code(200).body(random_key_hex())),
        );
        let url = server.url_str("/gateways");

        let cfg = plain_peer_args(dir.path())
            .build_with_gateway_sources(&url, &[])
            .await
            .unwrap();

        assert_eq!(
            cfg.gateways.iter().map(|g| &g.address).collect::<Vec<_>>(),
            vec![&Address::Hostname("example.com".to_string())]
        );
        assert!(fs::read_to_string(&file).unwrap().contains("example.com"));
        assert_eq!(cfg.network_api.ignored_empty_gateways_file, Some(file));
        let replay = replay_ignored_empty_gateways_file(&cfg);
        assert!(
            replay.iter().any(|l| is_empty_list_warning(l)),
            "captured: {replay:?}"
        );
    }

    /// Nothing is recorded, and the replay is silent, for an absent file.
    #[tokio::test]
    async fn absent_gateways_file_records_no_warning() {
        let dir = tempfile::tempdir().unwrap();
        let key = random_key_hex();
        let (cfg, logs) = build_capturing(plain_peer_args(dir.path()), &one_fallback(&key)).await;
        assert!(build_capture_is_live(&logs), "dead capture: {logs:?}");
        assert_eq!(cfg.network_api.ignored_empty_gateways_file, None);
        assert!(replay_ignored_empty_gateways_file(&cfg).is_empty());
    }

    #[tokio::test]
    async fn non_empty_gateways_file_records_no_warning() {
        let dir = tempfile::tempdir().unwrap();
        write_cached_gateways(dir.path(), &[("gw-a.example:31337", "cached_a.pub")]);
        let key = random_key_hex();
        let (cfg, logs) = build_capturing(plain_peer_args(dir.path()), &one_fallback(&key)).await;
        assert!(build_capture_is_live(&logs), "dead capture: {logs:?}");
        assert_eq!(cfg.network_api.ignored_empty_gateways_file, None);
        assert!(replay_ignored_empty_gateways_file(&cfg).is_empty());
    }

    /// `--skip-load-from-network` is the supported isolation: an empty file is
    /// honoured there, so nothing is ignored.
    #[tokio::test]
    async fn empty_gateways_file_with_skip_flag_records_no_warning() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("gateways.toml"), "gateways = []\n").unwrap();
        let mut args = plain_peer_args(dir.path());
        args.network_api.skip_load_from_network = true;
        let key = random_key_hex();
        let (cfg, logs) = build_capturing(args, &one_fallback(&key)).await;
        assert!(build_capture_is_live(&logs), "dead capture: {logs:?}");
        assert!(cfg.gateways.is_empty());
        assert_eq!(cfg.network_api.ignored_empty_gateways_file, None);
        assert!(replay_ignored_empty_gateways_file(&cfg).is_empty());
    }

    #[tokio::test]
    async fn empty_gateways_file_in_local_mode_records_no_warning() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("gateways.toml"), "gateways = []\n").unwrap();
        let mut args = plain_peer_args(dir.path());
        args.mode = Some(OperationMode::Local);
        let (cfg, logs) = build_capturing(args, &[]).await;
        assert!(build_capture_is_live(&logs), "dead capture: {logs:?}");
        assert_eq!(cfg.network_api.ignored_empty_gateways_file, None);
        assert!(replay_ignored_empty_gateways_file(&cfg).is_empty());
    }

    /// `freenet local` on a fresh config dir creates no gateways.toml.
    #[tokio::test]
    async fn local_mode_does_not_create_an_empty_gateways_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut args = plain_peer_args(dir.path());
        args.mode = Some(OperationMode::Local);
        let cfg = args
            .build_with_gateway_sources("http://127.0.0.1:9/unused", &[])
            .await
            .unwrap();
        assert!(cfg.gateways.is_empty());
        assert!(!dir.path().join("gateways.toml").exists());
    }

    /// `freenet local` with no `--gateway`, sharing a config dir with a network
    /// node, leaves that node's list alone instead of overwriting it with an
    /// empty one. (With `--gateway X`, local mode still writes `[X]`.)
    #[tokio::test]
    async fn local_mode_without_gateway_flag_leaves_an_existing_list_alone() {
        let dir = tempfile::tempdir().unwrap();
        write_cached_gateways(dir.path(), &[("gw-a.example:31337", "cached_a.pub")]);
        let before = fs::read_to_string(dir.path().join("gateways.toml")).unwrap();
        let mut args = plain_peer_args(dir.path());
        args.mode = Some(OperationMode::Local);
        args.build_with_gateway_sources("http://127.0.0.1:9/unused", &[])
            .await
            .unwrap();
        assert_eq!(
            fs::read_to_string(dir.path().join("gateways.toml")).unwrap(),
            before
        );
    }

    /// A first-boot gateway with the index unreachable and nothing to fall back
    /// on still starts (disjoint) and writes no file.
    #[tokio::test]
    async fn first_boot_gateway_without_gateways_writes_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut args = plain_peer_args(dir.path());
        args.network_api.is_gateway = true;
        args.network_api.public_address = Some("198.51.100.7".parse().unwrap());
        args.network_api.public_port = Some(31337);
        let (_server, index_url) = failing_gateways_index_server();
        let cfg = args
            .build_with_gateway_sources(&index_url, &[])
            .await
            .unwrap();
        assert!(cfg.is_gateway);
        assert!(cfg.gateways.is_empty());
        assert!(!dir.path().join("gateways.toml").exists());
    }

    /// A first-boot non-gateway peer with a public identity (`peer_id` is
    /// `Some`), the index unreachable and nothing to fall back on, starts
    /// disjoint and writes no file.
    #[tokio::test]
    async fn first_boot_public_peer_without_gateways_writes_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut args = plain_peer_args(dir.path());
        args.network_api.public_address = Some("198.51.100.7".parse().unwrap());
        args.network_api.public_port = Some(31337);
        let (_server, index_url) = failing_gateways_index_server();
        let cfg = args
            .build_with_gateway_sources(&index_url, &[])
            .await
            .unwrap();
        assert!(!cfg.is_gateway);
        assert!(cfg.gateways.is_empty());
        assert!(!dir.path().join("gateways.toml").exists());
    }

    /// A file that already holds an empty list is not rewritten when the build
    /// ends with an empty list.
    #[tokio::test]
    async fn existing_empty_gateways_file_is_not_rewritten_by_an_empty_build() {
        let dir = tempfile::tempdir().unwrap();
        let hand_written = "# keep me\ngateways = []\n";
        fs::write(dir.path().join("gateways.toml"), hand_written).unwrap();
        let mut args = plain_peer_args(dir.path());
        args.network_api.is_gateway = true;
        args.network_api.public_address = Some("198.51.100.7".parse().unwrap());
        args.network_api.public_port = Some(31337);
        let (_server, index_url) = failing_gateways_index_server();
        args.build_with_gateway_sources(&index_url, &[])
            .await
            .unwrap();
        assert_eq!(
            fs::read_to_string(dir.path().join("gateways.toml")).unwrap(),
            hand_written
        );
    }

    /// A non-empty result is still persisted when no file exists.
    #[tokio::test]
    async fn build_still_persists_a_non_empty_gateways_list() {
        let dir = tempfile::tempdir().unwrap();
        let key = random_key_hex();
        let cfg = plain_peer_args(dir.path())
            .build_with_gateway_sources("http://127.0.0.1:9/unused", &one_fallback(&key))
            .await
            .unwrap();
        assert_eq!(cfg.gateways.len(), 1);
        let written = fs::read_to_string(dir.path().join("gateways.toml")).unwrap();
        assert!(written.contains("gw-b.example:31338"), "{written}");
    }

    /// The replay must be CALLED from `run_node`, at statement position, after
    /// `set_logger`: `build()` runs before any subscriber exists and the same
    /// boot overwrites the file, so a call that moves before the logger, into
    /// another function, or into a comment loses the only notice (#5552).
    #[test]
    fn ignored_empty_gateways_file_is_reported_after_the_logger_in_run_node() {
        let main_src = include_str!("bin/freenet.rs");
        let run_node = extract_fn_body(
            main_src,
            "fn run_node(config_args: ConfigArgs) -> anyhow::Result<()>",
        );
        let at_statement = |needle: &str| {
            run_node
                .match_indices(needle)
                .find(|(i, _)| {
                    let line_start = run_node[..*i].rfind('\n').map_or(0, |n| n + 1);
                    run_node[line_start..*i].trim().is_empty()
                })
                .map(|(i, _)| i)
                .unwrap_or_else(|| {
                    panic!("run_node does not call `{needle}` at statement position")
                })
        };
        let logger = at_statement("freenet::config::set_logger(");
        let report = at_statement("config.log_ignored_empty_gateways_file();");
        let node = at_statement("run(config).await");
        assert!(
            logger < report && report < node,
            "log_ignored_empty_gateways_file must run after set_logger (or its warning \
             has no subscriber) and before the node starts"
        );
    }

    /// A gateway index server that answers every request with HTTP 500: the
    /// shape of the index host being down, as opposed to serving an empty file.
    fn failing_gateways_index_server() -> (Server, String) {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method("GET"))
                .times(..)
                .respond_with(status_code(500)),
        );
        let url = server.url_str("/gateways.toml");
        (server, url)
    }

    fn random_key_hex() -> String {
        hex::encode(TransportKeypair::new().public().as_bytes())
    }

    /// Non-gateway network-mode args rooted at `dir`, with no public identity
    /// (so `peer_id == None`, the ordinary NAT'd peer).
    fn plain_peer_args(dir: &Path) -> ConfigArgs {
        ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(dir.to_path_buf()),
                data_dir: Some(dir.to_path_buf()),
                log_dir: Some(dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                is_gateway: false,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn write_cached_gateways(dir: &Path, entries: &[(&str, &str)]) {
        let gateways = entries
            .iter()
            .map(|(hostname, key_file)| GatewayConfig {
                address: Address::Hostname(hostname.to_string()),
                public_key_path: dir.join(key_file),
                location: None,
                native: false,
            })
            .collect();
        fs::write(
            dir.join("gateways.toml"),
            toml::to_string(&Gateways { gateways }).unwrap(),
        )
        .unwrap();
    }

    /// The first-boot outage case: the index is unreachable and no
    /// `gateways.toml` cache exists yet. On main the peer refused to start
    /// ("Cannot initialize node without gateways"); with a compiled-in list it
    /// starts with those gateways and keeps retrying them. Covers both an index
    /// that errors and one that serves nothing.
    #[tokio::test]
    async fn first_boot_with_index_down_uses_compiled_fallback_gateways() {
        for (label, (_server, index_url)) in [
            ("HTTP 500", failing_gateways_index_server()),
            ("empty body", empty_gateways_index_server()),
        ] {
            let temp_dir = tempfile::tempdir().unwrap();
            let dir = temp_dir.path();
            assert!(!dir.join("gateways.toml").exists());
            let key = random_key_hex();
            let fallback = [("gw-a.example:31337", key.as_str())];

            let cfg = plain_peer_args(dir)
                .build_with_gateway_sources(&index_url, &fallback)
                .await
                .unwrap_or_else(|e| {
                    panic!("{label}: a peer with a compiled-in fallback must start: {e}")
                });

            assert_eq!(
                cfg.gateways.iter().map(|g| &g.address).collect::<Vec<_>>(),
                vec![&Address::Hostname("gw-a.example:31337".to_string())],
                "{label}"
            );
            assert_eq!(
                fs::read_to_string(&cfg.gateways[0].public_key_path).unwrap(),
                key,
                "{label}: the fallback key must be written where NodeConfig reads it"
            );
        }
    }

    /// With an older cache on disk, the compiled-in list adds the gateways the
    /// cache lacks (e.g. one added to the index after the cache was written)
    /// and never displaces a cached entry: on an address collision the
    /// cache's entry, with its key, wins.
    #[tokio::test]
    async fn index_down_merges_compiled_fallback_after_cache() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path();
        write_cached_gateways(dir, &[("gw-a.example:31337", "cached_a.pub")]);
        let (_server, index_url) = failing_gateways_index_server();
        let key_a_compiled = random_key_hex();
        let key_b = random_key_hex();
        let fallback = [
            ("gw-a.example:31337", key_a_compiled.as_str()),
            ("gw-b.example:31338", key_b.as_str()),
        ];

        let cfg = plain_peer_args(dir)
            .build_with_gateway_sources(&index_url, &fallback)
            .await
            .unwrap();

        assert_eq!(
            cfg.gateways.iter().map(|g| &g.address).collect::<Vec<_>>(),
            vec![
                &Address::Hostname("gw-a.example:31337".to_string()),
                &Address::Hostname("gw-b.example:31338".to_string()),
            ]
        );
        assert_eq!(
            cfg.gateways[0].public_key_path,
            dir.join("cached_a.pub"),
            "the cached entry must win the collision, not the compiled-in one"
        );
        assert_eq!(
            fs::read_to_string(&cfg.gateways[1].public_key_path).unwrap(),
            key_b
        );
        // The merged set is persisted, as the cache alone was before: a peer
        // whose first boot was offline gets a cache, and the next successful
        // fetch replaces it wholesale.
        let persisted =
            parse_gateways_toml(&fs::read_to_string(dir.join("gateways.toml")).unwrap(), "t")
                .unwrap();
        assert_eq!(
            persisted
                .gateways
                .iter()
                .map(|g| &g.address)
                .collect::<Vec<_>>(),
            cfg.gateways.iter().map(|g| &g.address).collect::<Vec<_>>()
        );
    }

    /// A secrets dir the key cannot be written to skips the fallback instead
    /// of failing startup; the cache still bootstraps the node.
    #[test]
    fn compiled_fallback_skips_entries_whose_key_cannot_be_written() {
        let dir = tempfile::tempdir().unwrap();
        // A regular file where the secrets DIRECTORY should be.
        let not_a_dir = dir.path().join("secrets");
        fs::write(&not_a_dir, "").unwrap();
        let key = random_key_hex();
        let gateways = compiled_fallback_gateways(&[("gw.example:1", key.as_str())], &not_a_dir);
        assert!(gateways.gateways.is_empty());
    }

    /// A gateway with the index down gets the compiled-in list too, just as a
    /// successful fetch would give it the index (an official gateway drops
    /// its own entry later, by key, in `NodeConfig::new`).
    #[tokio::test]
    async fn gateway_with_index_down_also_uses_compiled_fallback() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path();
        let (_server, index_url) = failing_gateways_index_server();
        let mut args = plain_peer_args(dir);
        args.network_api.is_gateway = true;
        args.network_api.public_address = Some("203.0.113.10".parse().unwrap());
        args.network_api.public_port = Some(31337);
        args.network_api.network_port = Some(31337);
        let key = random_key_hex();
        let fallback = [("gw-a.example:31337", key.as_str())];

        let cfg = args
            .build_with_gateway_sources(&index_url, &fallback)
            .await
            .unwrap();

        assert!(cfg.is_gateway);
        assert_eq!(
            cfg.gateways.iter().map(|g| &g.address).collect::<Vec<_>>(),
            vec![&Address::Hostname("gw-a.example:31337".to_string())]
        );
    }

    /// A successful fetch is authoritative: the compiled-in list is not
    /// merged, so retiring a gateway from the index still retires it.
    #[tokio::test]
    async fn successful_index_fetch_ignores_compiled_fallback() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path();
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/gateways.toml")).respond_with(
                status_code(200).body(
                    r#"
                    [[gateways]]
                    public_key = "keys/gw-c.pub"

                    [gateways.address]
                    hostname = "gw-c.example:31337"
                    "#,
                ),
            ),
        );
        server.expect(
            Expectation::matching(request::path("/keys/gw-c.pub"))
                .respond_with(status_code(200).body(random_key_hex())),
        );
        let index_url = server.url_str("/gateways.toml");
        let key_b = random_key_hex();
        let fallback = [("gw-b.example:31338", key_b.as_str())];

        let cfg = plain_peer_args(dir)
            .build_with_gateway_sources(&index_url, &fallback)
            .await
            .unwrap();

        assert_eq!(
            cfg.gateways.iter().map(|g| &g.address).collect::<Vec<_>>(),
            vec![&Address::Hostname("gw-c.example:31337".to_string())]
        );
    }

    /// `--skip-load-from-network` runs isolated networks from the on-disk file
    /// alone; the compiled-in production gateways must never leak into them.
    #[tokio::test]
    async fn skip_load_from_network_never_uses_compiled_fallback() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path();
        write_cached_gateways(dir, &[("gw-a.example:31337", "cached_a.pub")]);
        let mut args = plain_peer_args(dir);
        args.network_api.skip_load_from_network = true;
        let key_b = random_key_hex();
        let fallback = [("gw-b.example:31338", key_b.as_str())];

        let cfg = args
            .build_with_gateway_sources("http://127.0.0.1:9/unused", &fallback)
            .await
            .unwrap();

        assert_eq!(
            cfg.gateways.iter().map(|g| &g.address).collect::<Vec<_>>(),
            vec![&Address::Hostname("gw-a.example:31337".to_string())]
        );
    }

    /// A malformed compiled-in key skips that entry rather than failing
    /// startup, and the well-formed entries are still used.
    #[test]
    fn compiled_fallback_skips_entries_with_invalid_keys() {
        let dir = tempfile::tempdir().unwrap();
        let good = random_key_hex();
        let entries = [
            ("bad-hex.example:1", "not hex"),
            ("short.example:2", "abcd"),
            ("good.example:3", good.as_str()),
        ];
        let gateways = compiled_fallback_gateways(&entries, dir.path());
        assert_eq!(
            gateways
                .gateways
                .iter()
                .map(|g| &g.address)
                .collect::<Vec<_>>(),
            vec![&Address::Hostname("good.example:3".to_string())]
        );
    }

    /// The shipped list: non-empty, every key a 32-byte X25519 key, every
    /// address `host:port` with a valid port, and no address listed twice.
    #[test]
    fn fallback_gateways_are_well_formed() {
        assert!(!FALLBACK_GATEWAYS.is_empty());
        let mut seen = HashSet::new();
        for (hostname, key_text) in FALLBACK_GATEWAYS {
            TransportPublicKey::from_text(key_text).unwrap_or_else(|e| panic!("{hostname}: {e}"));
            let (host, port) = hostname
                .rsplit_once(':')
                .unwrap_or_else(|| panic!("{hostname}: expected host:port"));
            assert!(!host.is_empty(), "{hostname}: empty host");
            port.parse::<u16>()
                .unwrap_or_else(|e| panic!("{hostname}: bad port: {e}"));
            assert!(seen.insert(*hostname), "{hostname} listed twice");
        }
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            compiled_fallback_gateways(FALLBACK_GATEWAYS, dir.path())
                .gateways
                .len(),
            FALLBACK_GATEWAYS.len(),
            "no shipped entry may be skipped"
        );
    }

    /// Regression test for #3980: when `--skip-load-from-network` is combined
    /// with an explicit `--gateway` entry, the on-disk `gateways.toml` must
    /// NOT be merged into the result. Without this guarantee, a default-install
    /// machine whose `gateways.toml` lists public peers (e.g. nova/vega) would
    /// have those public peers dialed by an "isolated" test node — exactly
    /// the leak #3980 reported.
    ///
    /// Note: when --gateway is NOT supplied under skip_load_from_network, the
    /// on-disk gateways.toml IS still read — that path is the contract used
    /// by isolated test harnesses (e.g. freenet-test-network's Docker NAT)
    /// that pre-populate gateways.toml in a custom --config-dir.
    #[tokio::test]
    async fn test_skip_load_from_network_with_cli_gateway_ignores_on_disk_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();
        let gateways_file = config_dir.join("gateways.toml");

        // Pre-populate gateways.toml with a "production" gateway entry that
        // the test must NOT leak to the final config.
        let public_gateway_addr: SocketAddr = "203.0.113.99:31337".parse().unwrap();
        let preexisting = toml::to_string(&Gateways {
            gateways: vec![GatewayConfig {
                address: Address::HostAddress(public_gateway_addr),
                public_key_path: PathBuf::from("public_gateway.pub"),
                location: None,
                native: false,
            }],
        })
        .unwrap();
        fs::write(&gateways_file, preexisting).unwrap();

        let isolated_keypair = TransportKeypair::new();
        let isolated_key_hex = hex::encode(isolated_keypair.public().as_bytes());
        let isolated_addr: SocketAddr = "127.0.0.1:31338".parse().unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                gateway: Some(vec![format!("{isolated_addr},{isolated_key_hex}")]),
                skip_load_from_network: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args.build().await.unwrap();

        // The CLI-provided isolated gateway must be the ONLY entry. The public
        // gateway from the on-disk file must NOT leak into the final list.
        assert_eq!(cfg.gateways.len(), 1, "gateways={:?}", cfg.gateways);
        assert_eq!(
            cfg.gateways[0].address,
            Address::HostAddress(isolated_addr),
            "isolated gateway should be selected"
        );
        assert!(
            !cfg.gateways
                .iter()
                .any(|gw| gw.address == Address::HostAddress(public_gateway_addr)),
            "on-disk gateways.toml leaked into final config despite skip_load_from_network"
        );
    }

    /// Companion to #3980: under `--skip-load-from-network` with NO `--gateway`
    /// CLI entries, the on-disk `gateways.toml` MUST still be read. This is
    /// the contract used by isolated test harnesses (notably
    /// freenet-test-network's Docker NAT path) that pre-populate
    /// `gateways.toml` in a custom `--config-dir`. Regressed once during
    /// review of #4264 when the skip path was widened too aggressively;
    /// keep this test to pin the contract.
    #[tokio::test]
    async fn test_skip_load_from_network_without_cli_gateways_reads_on_disk_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();
        let gateways_file = config_dir.join("gateways.toml");

        let test_gateway_addr: SocketAddr = "10.20.30.40:31337".parse().unwrap();
        let preexisting = toml::to_string(&Gateways {
            gateways: vec![GatewayConfig {
                address: Address::HostAddress(test_gateway_addr),
                public_key_path: PathBuf::from("test_gateway.pub"),
                location: None,
                native: false,
            }],
        })
        .unwrap();
        fs::write(&gateways_file, preexisting).unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                is_gateway: false,
                // No --gateway / --gateways supplied; harness pre-populated
                // gateways.toml is the only bootstrap source.
                public_address: Some("198.51.100.1".parse().unwrap()),
                public_port: Some(31338),
                skip_load_from_network: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args.build().await.unwrap();
        assert_eq!(cfg.gateways.len(), 1, "gateways={:?}", cfg.gateways);
        assert_eq!(
            cfg.gateways[0].address,
            Address::HostAddress(test_gateway_addr),
            "on-disk gateways.toml must be honored when --gateway is not supplied"
        );
    }

    /// Pin: under `--skip-load-from-network --is-gateway`, the on-disk
    /// gateways.toml is NOT read regardless of whether `--gateway` is set.
    /// An isolated gateway runs without any bootstrap peers (unless inline
    /// `--gateways` JSON entries are supplied). This is the pre-existing
    /// behavior of the `skip_load && is_gateway` branch and matches the
    /// docstring contract.
    #[tokio::test]
    async fn test_skip_load_from_network_gateway_mode_ignores_on_disk_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();
        let gateways_file = config_dir.join("gateways.toml");

        // Pre-populate gateways.toml — must NOT leak into an isolated gateway.
        let leaked_addr: SocketAddr = "192.0.2.50:31337".parse().unwrap();
        let preexisting = toml::to_string(&Gateways {
            gateways: vec![GatewayConfig {
                address: Address::HostAddress(leaked_addr),
                public_key_path: PathBuf::from("leaked.pub"),
                location: None,
                native: false,
            }],
        })
        .unwrap();
        fs::write(&gateways_file, preexisting).unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                is_gateway: true,
                public_address: Some("198.51.100.1".parse().unwrap()),
                public_port: Some(31337),
                skip_load_from_network: true,
                // No --gateway supplied.
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args.build().await.unwrap();
        assert!(cfg.is_gateway);
        assert!(
            cfg.gateways.is_empty(),
            "isolated gateway must NOT read gateways.toml; got {:?}",
            cfg.gateways
        );
    }

    /// Pin: under `--skip-load-from-network --gateway X --gateways JSON_Y`,
    /// both the CLI entry and the JSON entry reach the final config — the
    /// new "strict additive --gateway" branch must preserve any inline
    /// --gateways JSON entries rather than silently dropping them.
    #[tokio::test]
    async fn test_skip_load_from_network_preserves_inline_gateways_with_cli_gateway() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();

        // Pre-populate gateways.toml with an entry that MUST NOT leak.
        let leaked_addr: SocketAddr = "192.0.2.99:31337".parse().unwrap();
        let preexisting = toml::to_string(&Gateways {
            gateways: vec![GatewayConfig {
                address: Address::HostAddress(leaked_addr),
                public_key_path: PathBuf::from("leaked.pub"),
                location: None,
                native: false,
            }],
        })
        .unwrap();
        fs::write(config_dir.join("gateways.toml"), preexisting).unwrap();

        // Inline --gateways JSON: a test gateway address.
        let json_keypair = TransportKeypair::new();
        let json_key_path = config_dir.join("json_gw.pub");
        fs::write(
            &json_key_path,
            hex::encode(json_keypair.public().as_bytes()),
        )
        .unwrap();
        let json_addr: SocketAddr = "10.10.10.10:31337".parse().unwrap();
        let json_inline = serde_json::to_string(&InlineGwConfig {
            address: json_addr,
            public_key_path: json_key_path,
            location: None,
        })
        .unwrap();

        // CLI --gateway: another distinct test gateway address.
        let cli_keypair = TransportKeypair::new();
        let cli_key_hex = hex::encode(cli_keypair.public().as_bytes());
        let cli_addr: SocketAddr = "10.20.20.20:31337".parse().unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                gateway: Some(vec![format!("{cli_addr},{cli_key_hex}")]),
                gateways: Some(vec![json_inline]),
                skip_load_from_network: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args.build().await.unwrap();
        let addrs: Vec<_> = cfg.gateways.iter().map(|gw| gw.address.clone()).collect();
        assert!(
            addrs.contains(&Address::HostAddress(cli_addr)),
            "CLI --gateway must be in final list: {addrs:?}"
        );
        assert!(
            addrs.contains(&Address::HostAddress(json_addr)),
            "Inline --gateways JSON entry must be in final list: {addrs:?}"
        );
        assert!(
            !addrs.contains(&Address::HostAddress(leaked_addr)),
            "On-disk gateways.toml must NOT leak when --gateway is supplied: {addrs:?}"
        );
        assert_eq!(
            addrs.len(),
            2,
            "expected exactly cli + json entries: {addrs:?}"
        );
    }

    /// Pin: `skip_load_from_network + is_gateway + --gateway X` with a public
    /// gateway in the on-disk gateways.toml. The pre-existing
    /// `skip_load && is_gateway` branch fires first and ignores the file;
    /// the post-block merge then prepends the CLI --gateway entry. Final
    /// gateways list must be exactly [X] with no on-disk leak. Covers the
    /// four-way combination flagged in re-review for #4264.
    #[tokio::test]
    async fn test_skip_load_from_network_isolated_gateway_with_cli_gateway_ignores_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_dir = temp_dir.path();

        let leaked_addr: SocketAddr = "192.0.2.77:31337".parse().unwrap();
        let preexisting = toml::to_string(&Gateways {
            gateways: vec![GatewayConfig {
                address: Address::HostAddress(leaked_addr),
                public_key_path: PathBuf::from("leaked.pub"),
                location: None,
                native: false,
            }],
        })
        .unwrap();
        fs::write(config_dir.join("gateways.toml"), preexisting).unwrap();

        let cli_keypair = TransportKeypair::new();
        let cli_key_hex = hex::encode(cli_keypair.public().as_bytes());
        let cli_addr: SocketAddr = "10.30.30.30:31337".parse().unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Network),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                is_gateway: true,
                public_address: Some("198.51.100.7".parse().unwrap()),
                public_port: Some(31337),
                gateway: Some(vec![format!("{cli_addr},{cli_key_hex}")]),
                skip_load_from_network: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args.build().await.unwrap();
        let addrs: Vec<_> = cfg.gateways.iter().map(|gw| gw.address.clone()).collect();
        assert!(cfg.is_gateway);
        assert_eq!(addrs.len(), 1, "expected only the CLI gateway: {addrs:?}");
        assert_eq!(addrs[0], Address::HostAddress(cli_addr));
        assert!(
            !addrs.contains(&Address::HostAddress(leaked_addr)),
            "isolated gateway leaked file content: {addrs:?}"
        );
    }

    #[tokio::test]
    async fn test_config_build_invalid_gateway_error() {
        // An unparseable --gateway value should propagate a clear error.
        let temp_dir = tempfile::tempdir().unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            network_api: NetworkArgs {
                gateway: Some(vec!["not-valid".into()]),
                ..Default::default()
            },
            ..Default::default()
        };

        let err = args.build().await.unwrap_err();
        assert!(
            err.to_string().contains("Failed to parse --gateway"),
            "Expected 'Failed to parse --gateway', got: {err}"
        );
    }

    #[tokio::test]
    async fn test_config_build_duplicate_gateway_entries() {
        // Two identical --gateway entries should be deduplicated to one.
        let keypair = TransportKeypair::new();
        let key_hex = hex::encode(keypair.public().as_bytes());
        let entry = format!("10.0.0.1:31337,{key_hex}");
        let temp_dir = tempfile::tempdir().unwrap();

        let args = ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: ConfigPathsArgs {
                config_dir: Some(temp_dir.path().to_path_buf()),
                data_dir: Some(temp_dir.path().to_path_buf()),
                log_dir: Some(temp_dir.path().to_path_buf()),
            },
            network_api: NetworkArgs {
                gateway: Some(vec![entry.clone(), entry]),
                ..Default::default()
            },
            ..Default::default()
        };

        let cfg = args.build().await.unwrap();
        assert_eq!(cfg.gateways.len(), 1);
    }

    #[test]
    fn test_parse_gateway_key_file_permissions() {
        let keypair = TransportKeypair::new();
        let key_hex = hex::encode(keypair.public().as_bytes());
        let tmp_dir = tempfile::tempdir().unwrap();

        let gw = parse_gateway(&format!("192.168.1.1:31337,{key_hex}"), tmp_dir.path()).unwrap();

        assert!(gw.public_key_path.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&gw.public_key_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "Key file should have 0600 permissions");
        }
    }

    // =========================================================================
    // Webapp cache root resolution
    // =========================================================================

    /// A non-empty override wins; an EMPTY one reads as unset.
    ///
    /// `FREENET_WEBAPP_CACHE_DIR=` yields `Some("")` from `var_os`, and taking
    /// that literally roots the cache at `PathBuf::new()`: every derived entry
    /// path becomes relative (written under the node's working directory) and
    /// the sweep's `read_dir("")` fails, so the size bound never runs. Silent,
    /// non-destructive, and exactly the unbounded cache this whole change
    /// exists to remove.
    ///
    /// Driven through `resolve_webapp_cache_dir` rather than by setting the
    /// variable: `set_var` is `unsafe` in edition 2024 precisely because tests
    /// share one process environment, and a racing writer here would be a
    /// flake, not a finding.
    #[test]
    fn an_empty_webapp_cache_dir_override_reads_as_unset() {
        let default = resolve_webapp_cache_dir(None);
        assert!(
            default.is_absolute() && default.ends_with("webapp_cache"),
            "premise: with no override the resolved root is the absolute XDG \
             default; got {}",
            default.display()
        );

        let explicit = std::path::PathBuf::from("/tmp/freenet-webapp-cache-test");
        assert_eq!(
            resolve_webapp_cache_dir(Some(explicit.clone().into_os_string())),
            explicit,
            "a non-empty override must be honoured verbatim"
        );

        assert_eq!(
            resolve_webapp_cache_dir(Some(std::ffi::OsString::new())),
            default,
            "an override that is set but EMPTY must fall back to the default \
             root. Honouring it roots the cache at \"\", which writes entries \
             under the process's working directory and disables the size sweep \
             entirely (read_dir(\"\") fails), with nothing logged or returned to \
             say so."
        );
    }

    /// `default_webapp_cache_dir` must consult the environment THROUGH the
    /// resolver above, not read it raw and not skip it.
    ///
    /// The test above proves the resolver's rule; this proves the rule is the
    /// one production runs. Deleting the `var_os` read (the operator override
    /// stops working) or bypassing `resolve_webapp_cache_dir` (the empty case
    /// comes back) both leave every other test in this file green.
    #[test]
    fn default_webapp_cache_dir_resolves_the_env_override() {
        let src = production_source();
        let body = extract_fn_body(src, "pub fn default_webapp_cache_dir()");
        let collapsed: String = body.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            collapsed.contains(concat!(
                "resolve_webapp_cache_dir(std::env::var_os(",
                "WEBAPP_CACHE_DIR_ENV))"
            )),
            "default_webapp_cache_dir must feed the environment read straight \
             into the resolver; anything else means the operator override or \
             the empty-value rule is no longer what production applies. Body: \
             `{collapsed}`"
        );
    }

    /// The standalone `WebsocketApiConfig` constructors resolve the REAL cache
    /// directory, deliberately, and this pins that as a decision rather than an
    /// accident.
    ///
    /// The obvious-looking alternative is to mirror `secrets_dir`, whose
    /// `Default` is an empty `PathBuf`, so that a test composing a server from
    /// `WebsocketApiConfig::default()` could not reach the developer's cache.
    /// Rejected, for three reasons:
    ///
    /// 1. Empty is not benign here. It is benign for `secrets_dir` only because
    ///    that field's consumer reads empty as "stamping disabled". This field's
    ///    consumer has no such rule: an empty root writes cache entries under
    ///    the process's working directory and skips the sweep (see
    ///    `an_empty_webapp_cache_dir_override_reads_as_unset`). Copying the
    ///    value without the consumer semantics copies the look of the
    ///    precedent, not its safety.
    /// 2. It would not close the door it is aimed at. `HttpClientApi::as_router`
    ///    is the direct router-composition entry a test would reach for, and it
    ///    resolves `default_webapp_cache_dir()` itself. Its signature is public
    ///    API and carries no cache root.
    /// 3. These constructors are the fallback for any future serving path that
    ///    is not `ConfigArgs::build()`, where an unbounded cache under an
    ///    arbitrary working directory would be strictly worse than a shared but
    ///    bounded one in the canonical location.
    ///
    /// The residual risk is documented on the field and made audible by
    /// `WebappCache::with_root`, which logs the resolved root once at startup.
    #[test]
    fn standalone_websocket_api_config_resolves_the_real_webapp_cache_dir() {
        let expected = default_webapp_cache_dir();
        assert_eq!(
            WebsocketApiConfig::default().webapp_cache_dir,
            expected,
            "Default must resolve the real cache root; see this test's rustdoc \
             before changing it to an empty path"
        );
        assert_eq!(
            WebsocketApiConfig::from(SocketAddr::from(([127, 0, 0, 1], 50509))).webapp_cache_dir,
            expected,
            "From<SocketAddr> must agree with Default; a split between them is \
             how one composition path silently gets a different cache"
        );
    }

    /// Production half of this file, for the source pins above.
    ///
    /// Cut at `mod tests {`, NOT at `#[cfg(test)]`: the latter also sits on
    /// individual test-only items elsewhere in the tree, so a future one landing
    /// above this module would truncate the slice and quietly disarm every pin
    /// that reads it. The needle is split so it cannot match its own source.
    fn production_source() -> &'static str {
        const FULL: &str = include_str!("config.rs");
        let cutoff = FULL
            .find(concat!("mod ", "tests {"))
            .expect("config.rs must have a test module");
        &FULL[..cutoff]
    }

    /// Body of the named function within `source`, brace-balanced.
    fn extract_fn_body<'a>(source: &'a str, signature_prefix: &str) -> &'a str {
        let start = source
            .find(signature_prefix)
            .unwrap_or_else(|| panic!("could not find {signature_prefix}"));
        let brace = source[start..].find('{').expect("fn signature has a body");
        let body_start = start + brace + 1;
        let bytes = source.as_bytes();
        let mut depth: i32 = 1;
        let mut i = body_start;
        while i < bytes.len() {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &source[body_start..i];
                    }
                }
                _ => {}
            }
            i += 1;
        }
        panic!("unterminated body for {signature_prefix}");
    }

    // ------------------------------------------------------------------
    // GHSA-824h-7x5x-wfmf — the client API defaults to loopback in BOTH
    // operation modes.
    //
    // Before this change `OperationMode::Network` defaulted the client API to
    // the wildcard `::`, so every host on the LAN could drive a fully
    // privileged control API (contract state, delegate secrets, key material)
    // on any node whose operator had done nothing but run `freenet network`.
    // `OperationMode` still governs ring participation and `secrets_dir(mode)`;
    // it no longer governs who may drive the client API.
    // ------------------------------------------------------------------

    /// Path of the `config.toml` a local-mode node in `dir` reads and writes
    /// (#6779), creating its directory so a test can write the file first.
    fn local_config_toml(dir: &std::path::Path) -> std::path::PathBuf {
        let local = dir.join(LOCAL_CONFIG_SUBDIR);
        std::fs::create_dir_all(&local).unwrap();
        local.join("config.toml")
    }

    /// Build a `ConfigArgs` in `mode` with everything unrelated to the client
    /// API pinned to something inert, so a test can vary only the ws-api knobs.
    fn ws_api_test_args(mode: OperationMode, config_dir: &std::path::Path) -> ConfigArgs {
        ConfigArgs {
            mode: Some(mode),
            config_paths: ConfigPathsArgs {
                config_dir: Some(config_dir.to_path_buf()),
                data_dir: Some(config_dir.to_path_buf()),
                log_dir: Some(config_dir.to_path_buf()),
            },
            network_api: NetworkArgs {
                // A public identity means the peer may bootstrap disjoint, so
                // an empty gateway index is not a build error and the test
                // stays focused on the ws-api resolution.
                public_address: Some("198.51.100.7".parse().unwrap()),
                public_port: Some(31337),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// #6779: `freenet local --ws-api-port 7510` must not move the network
    /// service (`freenet network`, no flags) off 7509. Both read the same
    /// config dir, and `build()` persists the effective config.
    #[tokio::test]
    async fn local_mode_port_does_not_persist_into_network_config() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut local = ws_api_test_args(OperationMode::Local, temp_dir.path());
        local.ws_api.ws_api_port = Some(7510);
        let local_cfg = local.build().await.expect("local build");
        assert_eq!(local_cfg.ws_api.port, 7510);

        let shared = temp_dir.path().join("config.toml");
        if let Ok(text) = std::fs::read_to_string(&shared) {
            assert!(
                !text.contains("7510"),
                "a local run rewrote the shared config.toml:\n{text}"
            );
        }

        // Flagless, like the installed service: `ConfigArgs::default()` seeds
        // the port, which a parsed command line without the flag does not.
        let mut network = ws_api_test_args(OperationMode::Network, temp_dir.path());
        network.ws_api.ws_api_port = None;
        let network_cfg = network
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build");
        assert_eq!(
            network_cfg.ws_api.port,
            default_ws_api_port(),
            "the network service must keep its own port after a local run chose another"
        );
    }

    /// #6779: a local node keeps its own choices across restarts in
    /// `local/config.toml`, and a network node's later rewrite of the shared
    /// file does not reach it.
    #[tokio::test]
    async fn local_mode_remembers_its_own_port_in_its_own_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut local = ws_api_test_args(OperationMode::Local, temp_dir.path());
        local.ws_api.ws_api_port = Some(7510);
        local.build().await.expect("first local build");

        let local_file = temp_dir
            .path()
            .join(LOCAL_CONFIG_SUBDIR)
            .join("config.toml");
        let text = std::fs::read_to_string(&local_file).expect("local config.toml written");
        assert!(
            text.contains("7510"),
            "local file must hold the choice:\n{text}"
        );

        let mut network = ws_api_test_args(OperationMode::Network, temp_dir.path());
        network.ws_api.ws_api_port = Some(7600);
        network
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build");

        let mut flagless = ws_api_test_args(OperationMode::Local, temp_dir.path());
        flagless.ws_api.ws_api_port = None;
        let again = flagless.build().await.expect("second local build");
        assert_eq!(
            again.ws_api.port, 7510,
            "a flagless local restart must read its own file, not the network one"
        );
    }

    /// #6779: until it has its own file, a local node starts from the shared
    /// one, so an operator's choices there (here a port) still apply. Seeding
    /// writes the local file and leaves the shared one byte-for-byte alone.
    #[tokio::test]
    async fn local_mode_seeds_from_shared_config_without_rewriting_it() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut network = ws_api_test_args(OperationMode::Network, temp_dir.path());
        network.ws_api.ws_api_port = Some(7600);
        network
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build");
        let shared = temp_dir.path().join("config.toml");
        let before = std::fs::read(&shared).expect("shared config.toml written");

        let mut flagless = ws_api_test_args(OperationMode::Local, temp_dir.path());
        flagless.ws_api.ws_api_port = None;
        let local = flagless.build().await.expect("local build");
        assert_eq!(
            local.ws_api.port, 7600,
            "local must seed from the shared file"
        );
        assert_eq!(
            std::fs::read(&shared).unwrap(),
            before,
            "a local run must not rewrite the shared config.toml"
        );
        assert!(
            temp_dir
                .path()
                .join(LOCAL_CONFIG_SUBDIR)
                .join("config.toml")
                .is_file(),
            "the local run must write its own file"
        );
    }

    /// #6779: a telemetry opt-out written to the shared file after a local
    /// node already has its own file still turns telemetry off for it.
    #[tokio::test]
    async fn shared_telemetry_opt_out_reaches_a_local_node_with_its_own_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let mut local_args = ws_api_test_args(OperationMode::Local, temp_dir.path());
        local_args.telemetry.enabled = Some(true);
        let local = local_args.build().await.expect("first local build");
        assert!(local.telemetry.enabled, "premise: local node opted in");

        let mut network = ws_api_test_args(OperationMode::Network, temp_dir.path());
        network.telemetry.enabled = Some(false);
        network
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build with opt-out");

        let again = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("second local build");
        assert!(
            !again.telemetry.enabled,
            "the shared opt-out must reach a local node that has its own file"
        );
        let local_table: toml::Table =
            toml::from_str(&std::fs::read_to_string(local_config_toml(temp_dir.path())).unwrap())
                .unwrap();
        assert_eq!(
            local_table.get("telemetry-enabled"),
            Some(&toml::Value::Boolean(true)),
            "the shared opt-out must not overwrite the local file's own choice"
        );

        // Lifting the opt-out in the shared file restores the local node's opt-in.
        let shared = temp_dir.path().join("config.toml");
        let lifted: String = std::fs::read_to_string(&shared)
            .unwrap()
            .lines()
            .filter(|l| !l.starts_with("telemetry-enabled"))
            .map(|l| format!("{l}\n"))
            .collect();
        std::fs::write(&shared, lifted).unwrap();
        let lifted = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("third local build");
        assert!(lifted.telemetry.enabled, "a lifted opt-out must not stick");
    }

    /// #6779: a local node notes, after the logger starts, that the shared
    /// file changed after its own was written, and stays quiet otherwise.
    #[tokio::test]
    async fn local_mode_notes_a_shared_file_edited_after_its_own() {
        let temp_dir = tempfile::tempdir().unwrap();
        let note = |cfg: &Config| {
            let (logs, guard) = crate::util::test_log_capture::install();
            cfg.log_config_file_notes();
            drop(guard);
            let logs = logs.lock().unwrap().clone();
            logs.iter()
                .any(|l| l.contains("freenet local reads only its own file"))
        };
        let first = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("local build");
        assert!(!note(&first), "no shared file: nothing to say");

        // A real seeding run: the local file is written after the shared one.
        let seeded_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        ws_api_test_args(OperationMode::Network, seeded_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build");
        let seeded = ws_api_test_args(OperationMode::Local, seeded_dir.path())
            .build()
            .await
            .expect("seeding local build");
        assert!(
            !note(&seeded),
            "right after seeding there is nothing to say"
        );

        let shared = temp_dir.path().join("config.toml");
        std::fs::copy(local_config_toml(temp_dir.path()), &shared).unwrap();
        let later = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        std::fs::File::options()
            .write(true)
            .open(&shared)
            .unwrap()
            .set_modified(later)
            .unwrap();
        let after_edit = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("local build after shared edit");
        assert!(note(&after_edit), "a newer shared file must be noted");

        // A shared file older than the local one (the state right after
        // seeding) is not noted.
        let earlier = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
        std::fs::File::options()
            .write(true)
            .open(&shared)
            .unwrap()
            .set_modified(earlier)
            .unwrap();
        let steady = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("local build with an older shared file");
        assert!(!note(&steady), "an older shared file must not be noted");
    }

    /// #6779: a telemetry opt-out already in the shared file when a local
    /// node first runs turns telemetry off from that first boot, is not
    /// copied into the local file, and is lifted with the shared file.
    #[tokio::test]
    async fn shared_telemetry_opt_out_applies_from_the_seeding_boot() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let mut network = ws_api_test_args(OperationMode::Network, temp_dir.path());
        network.telemetry.enabled = Some(false);
        network
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build with opt-out");
        let seeded = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("seeding local build");
        assert!(!seeded.telemetry.enabled);
        let local_table: toml::Table =
            toml::from_str(&std::fs::read_to_string(local_config_toml(temp_dir.path())).unwrap())
                .unwrap();
        assert_eq!(
            local_table.get("telemetry-enabled"),
            Some(&toml::Value::Boolean(false)),
            "the flip release always writes telemetry-enabled = false for rollback safety"
        );
    }

    /// #6779 with #6785: an explicit `--telemetry-enabled` on a local node
    /// decides that run over a shared opt-out, as it does over the node's own
    /// file, and is not saved over it.
    #[tokio::test]
    async fn an_explicit_local_telemetry_flag_beats_a_shared_opt_out_for_that_run() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let mut network = ws_api_test_args(OperationMode::Network, temp_dir.path());
        network.telemetry.enabled = Some(false);
        network
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build with opt-out");

        let mut flagged = ws_api_test_args(OperationMode::Local, temp_dir.path());
        flagged.telemetry.enabled = Some(true);
        let flagged = flagged.build().await.expect("flagged local build");
        assert!(
            flagged.telemetry.enabled,
            "the explicit flag decides this run"
        );
        let local_table: toml::Table =
            toml::from_str(&std::fs::read_to_string(local_config_toml(temp_dir.path())).unwrap())
                .unwrap();
        assert_eq!(
            local_table.get("telemetry-enabled"),
            Some(&toml::Value::Boolean(true)),
            "the explicit local opt-in is saved in the local file"
        );

        let again = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("flagless local build");
        assert!(!again.telemetry.enabled, "the shared opt-out applies again");

        let shared = temp_dir.path().join("config.toml");
        let lifted: String = std::fs::read_to_string(&shared)
            .unwrap()
            .lines()
            .filter(|l| !l.starts_with("telemetry-enabled"))
            .map(|l| format!("{l}\n"))
            .collect();
        std::fs::write(&shared, lifted).unwrap();
        let lifted = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("local build after lifting");
        assert!(
            lifted.telemetry.enabled,
            "lifting the shared opt-out restores the local opt-in"
        );
    }

    /// #6779: `freenet local --telemetry-enabled false` is the local node's
    /// own opt-out, kept in its file even while seeding.
    #[tokio::test]
    async fn a_local_command_line_opt_out_is_kept_in_the_local_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        ws_api_test_args(OperationMode::Network, temp_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build");
        let mut local = ws_api_test_args(OperationMode::Local, temp_dir.path());
        local.telemetry.enabled = Some(false);
        local
            .build()
            .await
            .expect("seeding local build with opt-out");
        let again = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("flagless local build");
        assert!(!again.telemetry.enabled, "the local opt-out must persist");
    }

    /// #6779: a shared file that exists but does not parse is reported to a
    /// bare `freenet`; the local file's mode does not quietly take over.
    #[tokio::test]
    async fn modeless_boot_reports_a_broken_shared_file_instead_of_going_local() {
        let temp_dir = tempfile::tempdir().unwrap();
        ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("local build");
        std::fs::write(temp_dir.path().join("config.toml"), "not toml [\n").unwrap();

        let mut bare = ws_api_test_args(OperationMode::Local, temp_dir.path());
        bare.mode = None;
        bare.ws_api.ws_api_port = None;
        let built = bare.build().await;
        let err = match built {
            Ok(cfg) => panic!(
                "expected the broken shared file to be reported, got {:?}",
                cfg.mode
            ),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("TOML parse error"), "unexpected error: {err}");
    }

    /// #6779: with no shared file, a local file that does not parse is
    /// reported to a bare `freenet`, which does not start a network node.
    #[tokio::test]
    async fn modeless_boot_reports_a_broken_local_only_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::write(local_config_toml(temp_dir.path()), "not toml [\n").unwrap();
        let mut bare = ws_api_test_args(OperationMode::Local, temp_dir.path());
        bare.mode = None;
        bare.ws_api.ws_api_port = None;
        let err = match bare.build().await {
            Ok(cfg) => panic!(
                "expected the broken local file to be reported, got {:?}",
                cfg.mode
            ),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("TOML parse error"), "unexpected error: {err}");
        assert!(!temp_dir.path().join("config.toml").exists());
    }

    /// #6779: with no shared file, a local file hand-edited to say
    /// `mode = "network"` is not read by a bare `freenet`, so its settings
    /// are not written into the shared file.
    #[tokio::test]
    async fn modeless_boot_does_not_copy_a_network_mode_local_file_into_the_shared_one() {
        let temp_dir = tempfile::tempdir().unwrap();
        ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build()
            .await
            .expect("local build");
        let local = local_config_toml(temp_dir.path());
        let edited: String = std::fs::read_to_string(&local)
            .unwrap()
            .lines()
            .filter(|l| !l.starts_with("ws-api-port"))
            .map(|l| format!("{l}\n"))
            .collect::<String>()
            .replace("mode = \"local\"", "mode = \"network\"")
            + "ws-api-port = 7510\n";
        assert!(edited.contains("mode = \"network\""), "{edited}");
        std::fs::write(&local, edited).unwrap();

        let (_server, index_url) = empty_gateways_index_server();
        let mut bare = ws_api_test_args(OperationMode::Local, temp_dir.path());
        bare.mode = None;
        bare.ws_api.ws_api_port = None;
        let built = bare
            .build_with_gateways_index(&index_url)
            .await
            .expect("modeless build");
        assert_eq!(built.mode, OperationMode::Network);
        let shared = std::fs::read_to_string(temp_dir.path().join("config.toml")).unwrap();
        assert!(
            !shared.contains("ws-api-port = 7510"),
            "the local file's port leaked into the shared file: {shared}"
        );

        // Same edit while the shared file is a `mode = "local"` leftover from
        // an older `freenet local`.
        let shared_path = temp_dir.path().join("config.toml");
        let leftover = shared.replace("mode = \"network\"", "mode = \"local\"");
        assert!(leftover.contains("mode = \"local\""), "{leftover}");
        std::fs::write(&shared_path, &leftover).unwrap();
        let edited = std::fs::read_to_string(&local).unwrap();
        assert!(edited.contains("mode = \"network\""), "{edited}");
        let mut bare = ws_api_test_args(OperationMode::Local, temp_dir.path());
        bare.mode = None;
        bare.ws_api.ws_api_port = None;
        bare.build_with_gateways_index(&index_url)
            .await
            .expect("modeless build with a leftover shared file");
        let shared = std::fs::read_to_string(&shared_path).unwrap();
        assert!(
            !shared.contains("ws-api-port = 7510"),
            "with a leftover shared file, the local port leaked into it: {shared}"
        );
    }

    /// #6779: bare `freenet` on a machine that has only run `freenet local`
    /// (no shared file) stays in local mode and reads the local file.
    #[tokio::test]
    async fn modeless_boot_with_only_a_local_file_stays_local() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut local = ws_api_test_args(OperationMode::Local, temp_dir.path());
        local.ws_api.ws_api_port = Some(7510);
        local.build().await.expect("local build");
        assert!(
            !temp_dir.path().join("config.toml").exists(),
            "premise: no shared file"
        );

        let mut bare = ws_api_test_args(OperationMode::Local, temp_dir.path());
        bare.mode = None;
        bare.ws_api.ws_api_port = None;
        let cfg = bare.build().await.expect("modeless build");
        assert_eq!(cfg.mode, OperationMode::Local);
        assert_eq!(cfg.ws_api.port, 7510);
        assert!(!temp_dir.path().join("config.toml").exists());
    }

    /// #6779: with both files present, a flagless network build reads the
    /// shared file and never the local one.
    #[tokio::test]
    async fn network_mode_ignores_the_local_config_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let mut network = ws_api_test_args(OperationMode::Network, temp_dir.path());
        network.ws_api.ws_api_port = Some(7600);
        network
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build");
        let mut local = ws_api_test_args(OperationMode::Local, temp_dir.path());
        local.ws_api.ws_api_port = Some(7510);
        local.build().await.expect("local build");
        let local_text = std::fs::read_to_string(local_config_toml(temp_dir.path())).unwrap();
        assert!(
            local_text.contains("7510"),
            "premise: the local file holds 7510"
        );

        let mut flagless = ws_api_test_args(OperationMode::Network, temp_dir.path());
        flagless.ws_api.ws_api_port = None;
        let cfg = flagless
            .build_with_gateways_index(&index_url)
            .await
            .expect("flagless network build");
        assert_eq!(cfg.ws_api.port, 7600);
    }

    /// #6779: bare `freenet` (no mode on the command line) whose shared file
    /// says `mode = "local"` resolves to local mode, writes `local/`, and
    /// must read that same file on its next boot.
    #[tokio::test]
    async fn modeless_boot_resolving_to_local_reads_the_file_it_wrote() {
        let temp_dir = tempfile::tempdir().unwrap();
        // The shared file an older `freenet local` left behind.
        let mut old_local = ws_api_test_args(OperationMode::Local, temp_dir.path());
        old_local.ws_api.ws_api_port = None;
        old_local.build().await.expect("seed build");
        std::fs::copy(
            local_config_toml(temp_dir.path()),
            temp_dir.path().join("config.toml"),
        )
        .unwrap();
        std::fs::remove_dir_all(temp_dir.path().join(LOCAL_CONFIG_SUBDIR)).unwrap();

        let mut first = ws_api_test_args(OperationMode::Local, temp_dir.path());
        first.mode = None;
        first.ws_api.ws_api_port = Some(7510);
        let cfg = first.build().await.expect("first modeless build");
        assert_eq!(
            cfg.mode,
            OperationMode::Local,
            "premise: the file chose local"
        );

        let mut second = ws_api_test_args(OperationMode::Local, temp_dir.path());
        second.mode = None;
        second.ws_api.ws_api_port = None;
        let cfg = second.build().await.expect("second modeless build");
        assert_eq!(
            cfg.ws_api.port, 7510,
            "a modeless boot that writes local/ must read it back"
        );
    }

    /// #6779 upgrade case: a local node on a read-only config dir that has
    /// only the shared file must still start. It cannot create `local/`, so
    /// it runs from the shared file and records the failed write.
    #[cfg(unix)]
    #[tokio::test]
    async fn local_mode_starts_from_a_read_only_shared_config_dir() {
        use std::os::unix::fs::PermissionsExt;
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let mut network = ws_api_test_args(OperationMode::Network, temp_dir.path());
        network.ws_api.ws_api_port = Some(7600);
        network
            .build_with_gateways_index(&index_url)
            .await
            .expect("network build");
        let shared = temp_dir.path().join("config.toml");
        let before = std::fs::read(&shared).unwrap();

        // Separate data dir so only the config dir is read-only.
        let data_dir = tempfile::tempdir().unwrap();
        let set_mode = |p: &std::path::Path, mode: u32| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        set_mode(temp_dir.path(), 0o555);
        // Root ignores the modes, and then there is nothing to test.
        let writable = std::fs::File::create(temp_dir.path().join("probe")).is_ok();
        let mut local = ws_api_test_args(OperationMode::Local, temp_dir.path());
        local.config_paths.data_dir = Some(data_dir.path().to_path_buf());
        local.config_paths.log_dir = Some(data_dir.path().to_path_buf());
        local.ws_api.ws_api_port = None;
        let built = local.build().await;
        set_mode(temp_dir.path(), 0o755);
        if writable {
            return;
        }
        let built = built.expect("a read-only config dir must not stop a local node");
        assert_eq!(built.ws_api.port, 7600, "runs from the shared file");
        assert!(
            built.persist_failed.is_some(),
            "the failed write is recorded"
        );
        assert_eq!(std::fs::read(&shared).unwrap(), before);
    }

    /// #6779 sibling: `freenet local --gateway X` writes `[X]` as its
    /// gateways.toml, which must not replace the network node's list.
    #[tokio::test]
    async fn local_mode_gateway_list_does_not_replace_network_gateways_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let shared = temp_dir.path().join("gateways.toml");
        let mut local = ws_api_test_args(OperationMode::Local, temp_dir.path());
        let key_hex = hex::encode(TransportKeypair::new().public().as_bytes());
        local.network_api.gateway = Some(vec![format!("192.168.1.1:31337,{key_hex}")]);
        local.build().await.expect("local build");
        assert!(
            !shared.exists(),
            "a local run wrote the network node's gateways.toml"
        );
        assert!(
            temp_dir
                .path()
                .join(LOCAL_CONFIG_SUBDIR)
                .join("gateways.toml")
                .is_file(),
            "the local run's gateway list belongs in its own dir"
        );
    }

    #[tokio::test]
    async fn ws_api_defaults_to_loopback_in_network_mode() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let cfg = ws_api_test_args(OperationMode::Network, temp_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("build should succeed");

        assert_eq!(
            cfg.ws_api.address,
            default_local_address(),
            "a plain `freenet network` node must NOT expose its client API to the LAN"
        );
        assert!(cfg.ws_api.address.is_loopback());
    }

    #[tokio::test]
    async fn ws_api_defaults_to_loopback_in_local_mode() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let cfg = ws_api_test_args(OperationMode::Local, temp_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("build should succeed");

        assert_eq!(cfg.ws_api.address, default_local_address());
    }

    #[tokio::test]
    async fn ws_api_auto_widens_when_allowed_source_cidrs_is_set() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut args = ws_api_test_args(OperationMode::Network, temp_dir.path());
        // The canonical Tailscale invocation, which worked before this change
        // only because the default happened to be `::`.
        args.ws_api.allowed_source_cidrs = Some(vec!["100.64.0.0/10".to_string()]);

        let cfg = args
            .build_with_gateways_index(&index_url)
            .await
            .expect("build should succeed");

        assert_eq!(
            cfg.ws_api.address,
            default_listening_address(),
            "--allowed-source-cidrs is a no-op on a loopback listener, so it must widen the bind"
        );
    }

    /// `--allowed-host` must NOT widen the bind. It is a Host-header allowlist
    /// that works perfectly on loopback, and the same-host reverse proxy is its
    /// primary documented use — the only shape in which hosted mode honours
    /// `userToken` at all, since `decide_user_token` requires a loopback source.
    /// Widening for it would bind every interface in the commonest proxy
    /// deployment for no functional gain.
    #[tokio::test]
    async fn allowed_host_alone_does_not_widen_the_bind() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut args = ws_api_test_args(OperationMode::Network, temp_dir.path());
        args.ws_api.allowed_host = Some(vec!["node.example.org".to_string()]);

        let cfg = args
            .build_with_gateways_index(&index_url)
            .await
            .expect("build should succeed");

        assert_eq!(cfg.ws_api.address, default_local_address());
        assert_eq!(
            cfg.ws_api.allowed_hosts.len(),
            1,
            "the allowlist still applies"
        );
    }

    #[tokio::test]
    async fn explicit_ws_api_address_is_never_auto_widened() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        // This is try.freenet.org's exact shape: an explicit loopback bind
        // behind a reverse proxy that is named with --allowed-host. The
        // explicit flag must win, or the hardening would silently un-harden
        // the one deployment that already did the right thing.
        let mut args = ws_api_test_args(OperationMode::Network, temp_dir.path());
        args.ws_api.address = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        args.ws_api.allowed_host = Some(vec!["try.freenet.org".to_string()]);
        args.ws_api.allowed_source_cidrs = Some(vec!["100.64.0.0/10".to_string()]);

        let cfg = args
            .build_with_gateways_index(&index_url)
            .await
            .expect("build should succeed");

        assert_eq!(cfg.ws_api.address, IpAddr::V4(Ipv4Addr::LOCALHOST));
    }

    /// An empty allow-list grants nothing, so it must not be read as intent to
    /// widen. This is not hypothetical: the config-file merge hands `build()`
    /// the persisted `allowed-host = []` / `allowed-source-cidrs = []` that
    /// every already-booted node has in its `config.toml`.
    #[test]
    fn empty_allow_lists_do_not_widen() {
        for mode in [OperationMode::Network, OperationMode::Local] {
            assert_eq!(
                resolve_ws_api_address(mode, None, Some(&[]), None),
                (default_local_address(), WsApiAddressSource::DefaultLoopback)
            );
            assert_eq!(
                resolve_ws_api_address(mode, None, None, None),
                (default_local_address(), WsApiAddressSource::DefaultLoopback)
            );
        }
    }

    /// `FREENET_ALLOWED_HOST=` declared with no value — routine in a docker-compose
    /// `.env`, a k8s ConfigMap, or a systemd `Environment=` line — parses as
    /// `Some(vec![""])`. Reading that as intent would widen the bind on a node
    /// whose operator granted nothing.
    #[test]
    fn blank_allow_list_entries_do_not_widen() {
        assert_eq!(
            resolve_ws_api_address(
                OperationMode::Network,
                None,
                Some(&[String::new(), "   ".to_string()]),
                None,
            ),
            (default_local_address(), WsApiAddressSource::DefaultLoopback)
        );
    }

    /// Local mode has ALWAYS bound loopback, so there is no wide default to
    /// preserve there. Widening for it would mean this hardening OPENED a
    /// socket that used to be closed — the exact thing it exists to prevent.
    #[test]
    fn local_mode_never_auto_widens() {
        for hint in [None, Some(IpAddr::V4(Ipv4Addr::UNSPECIFIED))] {
            let (addr, source) = resolve_ws_api_address(
                OperationMode::Local,
                None,
                Some(&["100.64.0.0/10".to_string()]),
                hint,
            );
            assert_eq!(source, WsApiAddressSource::DefaultLoopback);
            assert!(
                addr.is_loopback(),
                "local mode must stay loopback, got {addr}"
            );
        }
    }

    #[test]
    fn resolve_ws_api_address_reports_how_it_decided() {
        let explicit = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50));
        for mode in [OperationMode::Network, OperationMode::Local] {
            assert_eq!(
                resolve_ws_api_address(mode, Some(explicit), None, None),
                (explicit, WsApiAddressSource::Explicit)
            );
        }
        assert_eq!(
            resolve_ws_api_address(
                OperationMode::Network,
                None,
                Some(&["10.0.0.0/8".to_string()]),
                None
            ),
            (default_listening_address(), WsApiAddressSource::AutoWidened)
        );
        // `--allowed-host` is deliberately NOT a widening trigger: it is fully
        // functional on a loopback socket, where the same-host reverse proxy —
        // the only shape in which hosted mode honours `userToken` — lives.
        assert_eq!(
            resolve_ws_api_address(OperationMode::Network, None, None, None),
            (default_local_address(), WsApiAddressSource::DefaultLoopback)
        );
    }

    /// The migration sentinel is "a value this code could have written", which
    /// must include the loopback default — see
    /// `remedy_still_works_after_the_upgrade_persisted_loopback`.
    #[test]
    fn auto_derivable_addresses_are_exactly_the_ones_this_code_writes() {
        for auto in [
            default_listening_address(),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            default_local_address(),
        ] {
            assert!(is_auto_derivable_ws_api_address(auto), "{auto}");
        }
        // `127.0.0.1` is auto-derivable too: it is what an IPv4-family node
        // re-derives to, so treating it as a choice would strand exactly the
        // hosts B1 exists to protect.
        assert!(is_auto_derivable_ws_api_address(IpAddr::V4(
            Ipv4Addr::LOCALHOST
        )));
        // A deliberately-pinned loopback ALIAS is a choice — this code never
        // writes one, which is why the sentinel enumerates instead of calling
        // `is_loopback()`.
        for chosen in [
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 5)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)),
        ] {
            assert!(!is_auto_derivable_ws_api_address(chosen), "{chosen}");
        }
    }

    /// The exposure warning fires on a non-loopback bind REGARDLESS of hosted
    /// mode (hosted mode does not expect a wide bind), and additionally on
    /// (non-loopback bind OR an `--allowed-host` reverse-proxy grant with hosted
    /// mode off). Both triggers matter: a proxy
    /// terminates the connection itself, so every visitor looks local to the
    /// node's own source-IP filters even when the bind is `127.0.0.1`.
    #[test]
    fn exposure_warning_fires_only_when_one_namespace_is_reachable_remotely() {
        let loopback = default_local_address();
        let wildcard = default_listening_address();
        let proxy = vec!["try.freenet.org".to_string()];

        // Quiet: the default single-user desktop node.
        assert_eq!(
            ws_api_shares_one_namespace_with_remote_clients(false, loopback, &[]),
            None
        );
        // Quiet: try.freenet.org's shape. A hosted node serves its client API
        // only to a connection that presents a user token.
        assert_eq!(
            ws_api_shares_one_namespace_with_remote_clients(true, loopback, &proxy),
            None
        );

        // Fires: reachable from other machines, one shared namespace. The
        // reason names the bind, which is the thing to change.
        let bind_reason = ws_api_shares_one_namespace_with_remote_clients(false, wildcard, &[])
            .expect("a wildcard bind with hosted mode off must warn");
        assert!(bind_reason.contains("non-loopback"), "{bind_reason}");

        // Fires: hosted mode does NOT make a wide bind safe. It honours a
        // token only from a loopback source behind a TLS proxy.
        let hosted_wide = ws_api_shares_one_namespace_with_remote_clients(true, wildcard, &proxy)
            .expect("a wildcard bind must warn even in hosted mode");
        assert!(hosted_wide.contains("hosted mode does"), "{hosted_wide}");

        // Fires: proxied with hosted mode off, the shape with no isolation.
        let proxy_reason = ws_api_shares_one_namespace_with_remote_clients(false, loopback, &proxy)
            .expect("a proxied node with hosted mode off must warn");
        assert!(proxy_reason.contains("--allowed-host"), "{proxy_reason}");
    }

    /// `build()` persists the RESOLVED config, so every node that has already
    /// booted in network mode carries the old auto-default
    /// `ws-api-address = "::"` in its `config.toml`. Merging that back would
    /// pin the entire existing fleet to the wildcard bind and leave the
    /// hardening reaching fresh installs only.
    #[tokio::test]
    async fn persisted_legacy_wildcard_address_is_re_derived_to_loopback() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        // First boot on the OLD code: resolve to `::` and persist it.
        let mut first = ws_api_test_args(OperationMode::Network, temp_dir.path());
        first.ws_api.address = Some(default_listening_address());
        let first_cfg = first
            .build_with_gateways_index(&index_url)
            .await
            .expect("first build should succeed");
        assert_eq!(first_cfg.ws_api.address, default_listening_address());
        let persisted =
            std::fs::read_to_string(temp_dir.path().join("config.toml")).expect("config persisted");
        assert!(
            persisted.contains(r#"ws-api-address = "::""#),
            "test premise: the wildcard must actually be written to config.toml, got:\n{persisted}"
        );

        // Second boot on the NEW code, flag-less: the persisted `::` is
        // recognised as the old auto-default and re-derived.
        let cfg = ws_api_test_args(OperationMode::Network, temp_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("second build should succeed");
        assert_eq!(
            cfg.ws_api.address,
            default_local_address(),
            "an upgrading node must stop exposing its client API to the LAN"
        );
    }

    /// Re-derivation must PRESERVE THE ADDRESS FAMILY, because the primary bind
    /// is fatal while only the companion is best-effort (`server.rs`
    /// `serve_dual_stack`).
    ///
    /// A node installed before #3648 persisted `0.0.0.0`. Re-deriving that to
    /// the IPv6 `::1` on a host with IPv6 disabled makes the primary bind fail
    /// with EAFNOSUPPORT — and `build()` has already rewritten `config.toml`
    /// before the bind is attempted, so the crash-loop rollback restores the
    /// previous binary onto a config that now says `::1` and it dies the same
    /// way. Rollback does not fire twice: the node is down for good. The
    /// brick-safety mechanism becomes the brick, reached through a VALUE change
    /// rather than the key change `code-style.md` already guards.
    #[tokio::test]
    async fn re_derivation_preserves_the_address_family() {
        for (persisted, expected) in [
            (
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                IpAddr::V4(Ipv4Addr::LOCALHOST),
            ),
            (
                IpAddr::V6(Ipv6Addr::UNSPECIFIED),
                IpAddr::V6(Ipv6Addr::LOCALHOST),
            ),
        ] {
            let temp_dir = tempfile::tempdir().unwrap();
            let (_server, index_url) = empty_gateways_index_server();

            let mut first = ws_api_test_args(OperationMode::Network, temp_dir.path());
            first.ws_api.address = Some(persisted);
            first
                .build_with_gateways_index(&index_url)
                .await
                .expect("first build should succeed");

            let cfg = ws_api_test_args(OperationMode::Network, temp_dir.path())
                .build_with_gateways_index(&index_url)
                .await
                .expect("second build should succeed");
            assert_eq!(
                cfg.ws_api.address, expected,
                "persisted {persisted} must re-derive within its own family; \
                 crossing families is a fatal bind on a single-stack host"
            );
        }
    }

    /// Same requirement for the auto-widen branch: an IPv4-family node that
    /// applies the documented remedy must widen to `0.0.0.0`, not `::`.
    #[tokio::test]
    async fn auto_widen_preserves_the_address_family() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut first = ws_api_test_args(OperationMode::Network, temp_dir.path());
        first.ws_api.address = Some(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        first
            .build_with_gateways_index(&index_url)
            .await
            .expect("first build should succeed");

        let mut remedied = ws_api_test_args(OperationMode::Network, temp_dir.path());
        remedied.ws_api.allowed_source_cidrs = Some(vec!["100.64.0.0/10".to_string()]);
        let cfg = remedied
            .build_with_gateways_index(&index_url)
            .await
            .expect("second build should succeed");
        assert_eq!(cfg.ws_api.address, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    }

    /// The migration keys on "a value this code could have written" and nothing
    /// else: a specific interface address is never auto-written, so it is an
    /// operator choice and must survive an upgrade untouched.
    ///
    /// Note `127.0.0.1` is deliberately NOT in this test any more. It became
    /// auto-derivable when re-derivation started preserving the address family
    /// — it is what an IPv4 node re-derives TO — so it round-trips to itself
    /// rather than being preserved. Same observable value, different mechanism;
    /// asserting it here would pass for the wrong reason. Its real coverage is
    /// `auto_derivable_addresses_are_exactly_the_ones_this_code_writes`.
    #[tokio::test]
    async fn persisted_explicit_address_survives_the_migration() {
        for chosen in [
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)),
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 5)),
        ] {
            let temp_dir = tempfile::tempdir().unwrap();
            let (_server, index_url) = empty_gateways_index_server();

            let mut first = ws_api_test_args(OperationMode::Network, temp_dir.path());
            first.ws_api.address = Some(chosen);
            first
                .build_with_gateways_index(&index_url)
                .await
                .expect("first build should succeed");

            let cfg = ws_api_test_args(OperationMode::Network, temp_dir.path())
                .build_with_gateways_index(&index_url)
                .await
                .expect("second build should succeed");
            assert_eq!(cfg.ws_api.address, chosen);
        }
    }

    /// The upgrade path for a Tailscale-style node whose systemd unit passes
    /// `--allowed-source-cidrs` on every boot: the migration drops the
    /// persisted `::` and auto-widening puts it straight back. Zero operator
    /// action, same bind as before the upgrade.
    #[tokio::test]
    async fn upgrading_node_with_cidr_grant_keeps_its_wildcard_bind() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut first = ws_api_test_args(OperationMode::Network, temp_dir.path());
        first.ws_api.address = Some(default_listening_address());
        first.ws_api.allowed_source_cidrs = Some(vec!["100.64.0.0/10".to_string()]);
        first
            .build_with_gateways_index(&index_url)
            .await
            .expect("first build should succeed");

        // Restart with the flag still in the invocation, as a service does.
        let mut second = ws_api_test_args(OperationMode::Network, temp_dir.path());
        second.ws_api.allowed_source_cidrs = Some(vec!["100.64.0.0/10".to_string()]);
        let cfg = second
            .build_with_gateways_index(&index_url)
            .await
            .expect("second build should succeed");
        assert_eq!(cfg.ws_api.address, default_listening_address());
        assert_eq!(cfg.ws_api.allowed_source_cidrs.len(), 1);
    }

    /// The auto-widen must NOT be sticky. A grant that only survives in
    /// `config.toml` cannot widen a later boot, or one run with the flag would
    /// pin the node to the wildcard forever and REMOVING the flag would never
    /// narrow it again — the hardening would permanently miss every node that
    /// ever set an allow-list.
    #[tokio::test]
    async fn a_persisted_cidr_grant_does_not_widen_a_later_flagless_boot() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut first = ws_api_test_args(OperationMode::Network, temp_dir.path());
        first.ws_api.allowed_source_cidrs = Some(vec!["100.64.0.0/10".to_string()]);
        let widened = first
            .build_with_gateways_index(&index_url)
            .await
            .expect("first build should succeed");
        assert_eq!(widened.ws_api.address, default_listening_address());

        // Flag removed from the invocation; only config.toml still names it.
        let cfg = ws_api_test_args(OperationMode::Network, temp_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("second build should succeed");
        assert_eq!(
            cfg.ws_api.address,
            default_local_address(),
            "a grant the operator no longer passes must not keep the socket wide"
        );
        // The list itself still applies to the source filter; only the BIND
        // decision is re-taken from this boot's flags.
        assert_eq!(cfg.ws_api.allowed_source_cidrs.len(), 1);
    }

    /// The exposure decision must survive onto the resolved `Config`, because
    /// that is the only way it reaches a log: `build()` runs before the tracing
    /// subscriber is installed, so anything it emits is dropped.
    #[tokio::test]
    async fn build_records_the_exposure_decision_for_later_reporting() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut args = ws_api_test_args(OperationMode::Network, temp_dir.path());
        args.ws_api.allowed_source_cidrs = Some(vec!["100.64.0.0/10".to_string()]);
        let widened = args
            .build_with_gateways_index(&index_url)
            .await
            .expect("build should succeed");
        assert_eq!(
            widened.ws_api.exposure.source,
            WsApiAddressSource::AutoWidened
        );
        assert_eq!(widened.ws_api.exposure.dropped_persisted_address, None);

        // A fresh dir, so the migration branch is the one under test.
        let upgrade_dir = tempfile::tempdir().unwrap();
        let mut first = ws_api_test_args(OperationMode::Network, upgrade_dir.path());
        first.ws_api.address = Some(default_listening_address());
        first
            .build_with_gateways_index(&index_url)
            .await
            .expect("first build should succeed");
        let migrated = ws_api_test_args(OperationMode::Network, upgrade_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("second build should succeed");
        assert_eq!(
            migrated.ws_api.exposure.dropped_persisted_address,
            Some(default_listening_address()),
            "the operator must be told their LAN clients just lost access"
        );
        assert_eq!(
            migrated.ws_api.exposure.source,
            WsApiAddressSource::DefaultLoopback
        );

        // Boot 3 in the same dir: the operator applies the documented remedy on
        // an ALREADY-MIGRATED node — config.toml holds the post-migration
        // loopback, and the CIDR grant arrives now. This is the sequence the
        // startup message actually points operators at, and it only works
        // because the sentinel treats loopback as auto-derivable: read back as
        // an operator choice it would take the Explicit short-circuit and the
        // remedy would silently do nothing.
        let mut widened_later = ws_api_test_args(OperationMode::Network, upgrade_dir.path());
        widened_later.ws_api.allowed_source_cidrs = Some(vec!["100.64.0.0/10".to_string()]);
        let cfg = widened_later
            .build_with_gateways_index(&index_url)
            .await
            .expect("third build should succeed");
        assert_eq!(cfg.ws_api.address, default_listening_address());
        assert_eq!(cfg.ws_api.exposure.source, WsApiAddressSource::AutoWidened);
        // Recorded, because the bind MOVED — and moved toward exposure. A
        // hardening change that widens a node whose config named loopback owes
        // the operator a loud line about it, which is why the notice is
        // directional rather than suppressed here.
        assert_eq!(
            cfg.ws_api.exposure.dropped_persisted_address,
            Some(default_local_address()),
            "widening past a persisted loopback address must be reported, not silent"
        );
    }

    /// D4 regression: the same remedy sequence, asserted on the BIND rather
    /// than on the exposure record, and starting from a node that is already
    /// migrated. `auto_widen_preserves_the_address_family` starts from a
    /// persisted wildcard, which is the migration boot, not the remedy.
    #[tokio::test]
    async fn remedy_still_works_after_the_upgrade_persisted_loopback() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        // Boot 1: pre-upgrade node with the old wildcard auto-default.
        let mut first = ws_api_test_args(OperationMode::Network, temp_dir.path());
        first.ws_api.address = Some(default_listening_address());
        first
            .build_with_gateways_index(&index_url)
            .await
            .expect("first build should succeed");

        // Boot 2: upgraded, flag-less. Re-derived to loopback and persisted.
        let migrated = ws_api_test_args(OperationMode::Network, temp_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("second build should succeed");
        assert_eq!(migrated.ws_api.address, default_local_address());
        let persisted =
            std::fs::read_to_string(temp_dir.path().join("config.toml")).expect("config persisted");
        assert!(
            !persisted.contains("ws-api-address"),
            "test premise: the re-derived loopback is the default, so it is not \
             written and the old wildcard is gone (#6675), got:\n{persisted}"
        );

        // Boot 3: the operator applies the documented remedy.
        let mut remedied = ws_api_test_args(OperationMode::Network, temp_dir.path());
        remedied.ws_api.allowed_source_cidrs = Some(vec!["100.64.0.0/10".to_string()]);
        let cfg = remedied
            .build_with_gateways_index(&index_url)
            .await
            .expect("third build should succeed");
        assert_eq!(
            cfg.ws_api.address,
            default_listening_address(),
            "the auto-widen remedy must still work once the migration has run"
        );
    }

    /// The notice must fire ONCE. Its filter has two clauses, and only one of
    /// them was covered: dropping `!persisted.is_loopback()` while keeping the
    /// other passes every other test, yet makes the notice reappear on every
    /// flagless boot forever — the tuned-out-log failure the migration comment
    /// exists to avoid. Boot three times and assert the third is silent.
    #[tokio::test]
    async fn the_loss_of_access_notice_does_not_repeat_after_the_migration_boot() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        let mut first = ws_api_test_args(OperationMode::Network, temp_dir.path());
        first.ws_api.address = Some(default_listening_address());
        first
            .build_with_gateways_index(&index_url)
            .await
            .expect("first build should succeed");

        let migrated = ws_api_test_args(OperationMode::Network, temp_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("migration boot should succeed");
        assert_eq!(
            migrated.ws_api.exposure.dropped_persisted_address,
            Some(default_listening_address()),
            "the migration boot must report the loss of access exactly once"
        );

        let steady = ws_api_test_args(OperationMode::Network, temp_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("third build should succeed");
        assert_eq!(steady.ws_api.address, default_local_address());
        assert_eq!(
            steady.ws_api.exposure.dropped_persisted_address, None,
            "re-announcing an unchanged bind on every boot is how a log line \
             gets tuned out"
        );
    }

    /// Source pin: the resolver and the reporting path must actually be wired
    /// in. A unit-tested pure function that nothing calls is a verification
    /// that cannot fail.
    ///
    /// Both halves matter and they live in different functions: `build()` must
    /// RESOLVE through the helper, and `Config::log_client_api_exposure` must
    /// be the thing that reports it (it cannot be reported from `build()`,
    /// which has no tracing subscriber yet).
    #[test]
    fn the_client_api_exposure_path_stays_wired_end_to_end() {
        let src = production_source();

        let build = extract_fn_body(src, "async fn build_with_gateway_sources(");
        assert!(
            build.contains("resolve_ws_api_address("),
            "build_with_gateway_sources no longer resolves the client-API bind through \
             the shared helper"
        );
        assert!(
            build.contains("exposure: ws_api_exposure"),
            "build_with_gateway_sources no longer records the exposure decision, so \
             nothing downstream can report it"
        );
        // `build()` legitimately warns about other things (gateway dedup, source
        // CIDRs), so pin the specific property: it must not CONSULT the exposure
        // predicate, because anything it decided to say about exposure would be
        // emitted before `set_logger` and silently dropped.
        assert!(
            !build.contains("ws_api_shares_one_namespace_with_remote_clients("),
            "the exposure warning must NOT be decided in build(): it runs before \
             set_logger, so the message would be silently dropped"
        );

        let report = extract_fn_body(src, "pub fn log_client_api_exposure(&self)");
        assert!(
            report.contains("ws_api_shares_one_namespace_with_remote_clients("),
            "log_client_api_exposure no longer consults the exposure predicate"
        );
        assert!(
            report.contains("tracing::warn!"),
            "log_client_api_exposure no longer warns about a shared-namespace exposure"
        );

        // A re-derivation that MOVED the bind is reported in whichever direction
        // it moved, and both branches must survive. The record-site filter is
        // pinned above, so re-applying the old "suppress the contradiction" fix
        // there fails — but deleting the widening `else` here achieves the same
        // silence and is invisible to every behavioural test, because nothing
        // asserts on emitted logs. That is the cannot-fail shape this function's
        // own comment block warns about, so pin the selection by its message
        // stems.
        for (stem, direction) in [
            ("can no longer reach this node's API", "narrowing"),
            ("widened the bind", "widening"),
        ] {
            assert!(
                report.contains(stem),
                "log_client_api_exposure no longer reports the {direction} \
                 re-derivation. Both directions must speak: silencing one is how \
                 a node that got MORE exposed stopped saying so."
            );
        }

        // Each renamed environment variable must keep its deprecation notice.
        // Dropping a pair from the array is silent: the operator's old-style
        // variable is then ignored with no explanation, which is exactly the
        // failure the loop exists to prevent.
        for legacy in ["WS_API_ADDRESS", "ALLOWED_HOST", "ALLOWED_SOURCE_CIDRS"] {
            assert!(
                report.contains(&format!("(\"{legacy}\", \"FREENET_{legacy}\")")),
                "log_client_api_exposure no longer reports a leftover `{legacy}`; a \
                 deployment relying on it goes loopback-only with no explanation"
            );
        }

        // The mode-keyed DEFAULT must not come back. Pin it on the resolver's
        // signature rather than on a text search of `build()`: `mode` is a
        // legitimate input (it scopes the compat auto-widen), so what must stay
        // true is that the no-flags branch is mode-independent — which the
        // behavioural test `empty_allow_lists_do_not_widen` asserts for both
        // modes. Here we only pin that the resolver is the single decision site.
        let resolver = extract_fn_body(src, "fn resolve_ws_api_address(");
        assert!(
            resolver.contains("WsApiAddressSource::DefaultLoopback"),
            "resolve_ws_api_address no longer has a loopback default branch"
        );

        // Cross-file: both helpers are called from exactly ONE place each, in a
        // different file, so deleting a call site leaves every test in this
        // module green while silently removing the only operator-facing signal
        // (and, for the merge, the flags that decide the bind). Scraping the
        // binary's source from HERE also avoids the self-match trap that an
        // `include_str!("freenet.rs")` inside that file's own test module would
        // hit, the same reason `production_source()` exists.
        let main_src = include_str!("bin/freenet.rs");
        let main_body = extract_fn_body(main_src, "fn freenet_main() -> anyhow::Result<()>");
        for (needle, why) in [
            (
                "config.log_client_api_exposure()",
                "nothing would report the client API's exposure — build() cannot, it \
                 runs before set_logger",
            ),
            (
                "merge_pre_subcommand_ws_api_args(",
                "flags placed before the subcommand would be silently discarded, \
                 leaving the node loopback-only against the operator's intent",
            ),
        ] {
            assert!(
                main_src.contains(needle),
                "bin/freenet.rs no longer calls `{needle}`: {why}"
            );
        }
        // The merge must run for BOTH subcommands, not just whichever one a
        // refactor happened to keep.
        assert_eq!(
            main_body
                .matches("merge_pre_subcommand_ws_api_args(")
                .count(),
            2,
            "merge_pre_subcommand_ws_api_args must be called from the Network arm \
             AND the Local arm"
        );
    }

    // --- #5798: Local mode's loopback `network-address` must not pin Network mode ---

    /// Boot `mode` in `dir` with `address` passed as a flag (or no flag), as a
    /// non-gateway unless `gateway` is set.
    async fn boot_network_address(
        dir: &std::path::Path,
        mode: OperationMode,
        address: Option<IpAddr>,
        gateway: bool,
    ) -> Config {
        let (_server, index_url) = empty_gateways_index_server();
        let mut args = ws_api_test_args(mode, dir);
        args.network_api.address = address;
        args.network_api.is_gateway = gateway;
        args.build_with_gateways_index(&index_url)
            .await
            .expect("build should succeed")
    }

    /// The reported failure, in the shape the user's file actually had: every
    /// network boot since the Local one had rewritten config.toml, so it said
    /// `mode = "network"` AND `network-address = "::1"`. The node bound its P2P
    /// socket to loopback and never reached a gateway.
    #[tokio::test]
    async fn network_mode_ignores_persisted_loopback_network_address_5798() {
        let dir = tempfile::tempdir().unwrap();
        let loopback = IpAddr::V6(Ipv6Addr::LOCALHOST);
        boot_network_address(dir.path(), OperationMode::Network, Some(loopback), false).await;
        let persisted = std::fs::read_to_string(dir.path().join("config.toml")).unwrap();
        assert!(
            persisted.contains(r#"network-address = "::1""#)
                && persisted.contains(r#"mode = "network""#),
            "premise: config.toml must hold the reported shape:\n{persisted}"
        );

        let cfg = boot_network_address(dir.path(), OperationMode::Network, None, false).await;
        assert_eq!(
            cfg.network_api.address,
            default_listening_address(),
            "a non-gateway network node must not inherit a loopback P2P bind it was \
             never asked for: no peer can reach it"
        );
        assert_eq!(
            cfg.network_api.dropped_persisted_loopback,
            Some(loopback),
            "the discarded value must be recorded so startup can say what changed"
        );

        // Boot 3: the migrated value is what config.toml now holds, so there is
        // nothing left to report. Re-announcing an unchanged bind every boot is
        // how a log line gets tuned out.
        let rewritten = std::fs::read_to_string(dir.path().join("config.toml")).unwrap();
        assert!(
            !rewritten.contains("dropped") && !rewritten.contains("network-address"),
            "the migration boot must drop the loopback, write no default in its place \
             (#6675), and write nothing else: the \
             record is per-boot (`#[serde(skip)]`), and an older binary restored by \
             rollback must not meet a key it does not know:\n{rewritten}"
        );

        let steady = boot_network_address(dir.path(), OperationMode::Network, None, false).await;
        assert_eq!(steady.network_api.address, default_listening_address());
        assert_eq!(steady.network_api.dropped_persisted_loopback, None);
    }

    /// Releases before the loopback default moved to `::1` wrote `127.0.0.1`.
    /// That host has only ever been seen binding IPv4, which may be all it
    /// supports, so the re-derivation must stay in that family.
    #[tokio::test]
    async fn legacy_ipv4_loopback_network_address_rederives_to_ipv4_wildcard() {
        let dir = tempfile::tempdir().unwrap();
        let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
        boot_network_address(dir.path(), OperationMode::Network, Some(loopback), false).await;

        let cfg = boot_network_address(dir.path(), OperationMode::Network, None, false).await;
        assert_eq!(cfg.network_api.address, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(cfg.network_api.dropped_persisted_loopback, Some(loopback));
    }

    /// The root writer: a `freenet local` run must not leave a loopback
    /// `network-address` in the config.toml that `freenet network` shares.
    /// Local mode never binds the P2P socket, so the value only ever mattered
    /// to the next network boot.
    #[tokio::test]
    async fn local_mode_does_not_persist_a_loopback_network_address() {
        let dir = tempfile::tempdir().unwrap();
        let local = boot_network_address(dir.path(), OperationMode::Local, None, false).await;
        assert!(
            !local.network_api.address.is_loopback(),
            "Local mode resolved network-address to {}, which config.toml would carry \
             into the next network boot",
            local.network_api.address
        );

        let cfg = boot_network_address(dir.path(), OperationMode::Network, None, false).await;
        assert_eq!(cfg.network_api.address, default_listening_address());
        assert_eq!(
            cfg.network_api.dropped_persisted_loopback, None,
            "nothing was discarded, so nothing should be reported"
        );
    }

    /// An address passed on this boot is the operator's choice, loopback or
    /// not: local multi-peer test networks run every peer on loopback this way.
    #[tokio::test]
    async fn explicit_loopback_network_address_is_honoured() {
        let dir = tempfile::tempdir().unwrap();
        let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
        boot_network_address(dir.path(), OperationMode::Network, Some(loopback), false).await;

        let cfg =
            boot_network_address(dir.path(), OperationMode::Network, Some(loopback), false).await;
        assert_eq!(cfg.network_api.address, loopback);
        assert_eq!(cfg.network_api.dropped_persisted_loopback, None);
    }

    /// Only the two values this code has itself written are treated as
    /// re-derivable. Any other loopback address is an operator's edit.
    #[tokio::test]
    async fn persisted_loopback_alias_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let alias: IpAddr = "127.0.0.5".parse().unwrap();
        boot_network_address(dir.path(), OperationMode::Network, Some(alias), false).await;

        let cfg = boot_network_address(dir.path(), OperationMode::Network, None, false).await;
        assert_eq!(cfg.network_api.address, alias);
        assert_eq!(cfg.network_api.dropped_persisted_loopback, None);
    }

    /// A gateway's bind is an operator decision (local test gateways run on
    /// loopback), and Local mode never configured one, so leave it alone.
    #[tokio::test]
    async fn gateway_keeps_persisted_loopback_network_address() {
        let dir = tempfile::tempdir().unwrap();
        let loopback = IpAddr::V6(Ipv6Addr::LOCALHOST);
        boot_network_address(dir.path(), OperationMode::Network, Some(loopback), true).await;

        // `is_gateway` is restored from the file even without the flag.
        let cfg = boot_network_address(dir.path(), OperationMode::Network, None, false).await;
        assert!(cfg.is_gateway);
        assert_eq!(cfg.network_api.address, loopback);
        assert_eq!(cfg.network_api.dropped_persisted_loopback, None);
    }

    /// The file exactly as the old Local-mode writer left it, before any
    /// network boot had rewritten `mode`.
    #[tokio::test]
    async fn network_boot_migrates_a_file_written_by_old_local_mode() {
        let dir = tempfile::tempdir().unwrap();
        // Local mode now writes its own file (#6779); the old writer wrote
        // this one to the shared path the network node reads.
        boot_network_address(dir.path(), OperationMode::Local, None, false).await;
        let path = dir.path().join("config.toml");
        let written = std::fs::read_to_string(local_config_toml(dir.path())).unwrap();
        assert!(written.contains(r#"mode = "local""#), "premise:\n{written}");
        // The old Local-mode writer persisted every setting (#6675), including
        // the loopback address.
        let mut legacy: toml::Table = toml::from_str(&written).unwrap();
        legacy.remove(CONFIG_FORMAT_KEY);
        legacy.insert("network-address".into(), toml::Value::String("::1".into()));
        std::fs::write(&path, toml::to_string(&legacy).unwrap()).unwrap();

        let cfg = boot_network_address(dir.path(), OperationMode::Network, None, false).await;
        assert_eq!(cfg.network_api.address, default_listening_address());
        assert_eq!(
            cfg.network_api.dropped_persisted_loopback,
            Some(IpAddr::V6(Ipv6Addr::LOCALHOST))
        );
    }

    /// Local mode never binds the P2P socket, so it has no reason to touch a
    /// persisted value, and must not report one it did not drop.
    #[tokio::test]
    async fn local_boot_leaves_a_persisted_loopback_alone() {
        let dir = tempfile::tempdir().unwrap();
        let loopback = IpAddr::V6(Ipv6Addr::LOCALHOST);
        boot_network_address(dir.path(), OperationMode::Network, Some(loopback), false).await;

        let cfg = boot_network_address(dir.path(), OperationMode::Local, None, false).await;
        assert_eq!(cfg.network_api.address, loopback);
        assert_eq!(cfg.network_api.dropped_persisted_loopback, None);
    }

    /// `--is-gateway` on this boot exempts the node even when config.toml does
    /// not yet record it as a gateway.
    #[tokio::test]
    async fn gateway_flag_on_this_boot_keeps_persisted_loopback() {
        let dir = tempfile::tempdir().unwrap();
        let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
        boot_network_address(dir.path(), OperationMode::Network, Some(loopback), false).await;

        let cfg = boot_network_address(dir.path(), OperationMode::Network, None, true).await;
        assert_eq!(cfg.network_api.address, loopback);
        assert_eq!(cfg.network_api.dropped_persisted_loopback, None);
    }

    /// A node on a local or test network (`skip_load_from_network`) keeps its
    /// loopback bind: it does not load the public gateways, so loopback can be
    /// exactly what it needs. Restored from the file, like `is_gateway`.
    #[tokio::test]
    async fn local_network_node_keeps_persisted_loopback() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let mut first = ws_api_test_args(OperationMode::Network, dir.path());
        first.network_api.address = Some(loopback);
        first.network_api.skip_load_from_network = true;
        first
            .build_with_gateways_index(&index_url)
            .await
            .expect("first build should succeed");

        let cfg = ws_api_test_args(OperationMode::Network, dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("second build should succeed");
        assert!(cfg.network_api.skip_load_from_network);
        assert_eq!(cfg.network_api.address, loopback);
        assert_eq!(cfg.network_api.dropped_persisted_loopback, None);
    }

    /// The migration is reported once, after the logger exists. `build()`
    /// cannot log it, and config.toml is already rewritten, so this is the
    /// operator's only notice that the bind moved.
    #[tokio::test]
    async fn network_address_migration_is_reported_once() {
        let dir = tempfile::tempdir().unwrap();
        let loopback = IpAddr::V6(Ipv6Addr::LOCALHOST);
        boot_network_address(dir.path(), OperationMode::Network, Some(loopback), false).await;
        let migrated = boot_network_address(dir.path(), OperationMode::Network, None, false).await;
        let steady = boot_network_address(dir.path(), OperationMode::Network, None, false).await;

        let (logs, guard) = crate::util::test_log_capture::install();
        migrated.log_network_address_migration();
        let after_migration = logs.lock().unwrap().clone();
        logs.lock().unwrap().clear();
        steady.log_network_address_migration();
        drop(guard);
        let after_steady = logs.lock().unwrap().clone();

        assert!(
            after_migration
                .iter()
                .any(|l| l.starts_with("WARN") && l.contains("ignored=::1")),
            "the migration boot must warn naming the ignored value; captured: \
             {after_migration:?}"
        );
        assert!(
            after_steady.is_empty(),
            "a steady boot must say nothing; captured: {after_steady:?}"
        );
    }

    /// The one-shot migration report must be CALLED from `run_node`, at
    /// statement position, after `set_logger`: config.toml is already
    /// rewritten, so a call that moves before the logger, into another
    /// function, or into a comment loses the only notice (#5798).
    #[test]
    fn network_address_migration_is_reported_after_the_logger_in_run_node() {
        let main_src = include_str!("bin/freenet.rs");
        let run_node = extract_fn_body(
            main_src,
            "fn run_node(config_args: ConfigArgs) -> anyhow::Result<()>",
        );
        let at_statement = |needle: &str| {
            run_node
                .match_indices(needle)
                .find(|(i, _)| {
                    let line_start = run_node[..*i].rfind('\n').map_or(0, |n| n + 1);
                    run_node[line_start..*i].trim().is_empty()
                })
                .map(|(i, _)| i)
                .unwrap_or_else(|| {
                    panic!("run_node does not call `{needle}` at statement position")
                })
        };
        let logger = at_statement("freenet::config::set_logger(");
        let report = at_statement("config.log_network_address_migration();");
        let node = at_statement("run(config).await");
        assert!(
            logger < report && report < node,
            "log_network_address_migration must run after set_logger (or its one-shot \
             warning has no subscriber) and before the node starts (or a startup failure \
             loses it, with config.toml already rewritten)"
        );
    }

    /// The UDP-only keys must also keep parsing as CLI flags (a rollback must
    /// not meet an unknown flag in a service unit), in the shapes `ConfigArgs`
    /// accepts today.
    #[test]
    fn udp_only_transport_flags_still_parse() {
        let args = <ConfigArgs as clap::Parser>::try_parse_from([
            "freenet",
            "--min-bandwidth-per-connection",
            "2000000",
            "--streaming-threshold",
            "131072",
            "--ledbat-min-ssthresh",
            "204800",
            "--congestion-control",
            "bbr",
            "--bbr-startup-rate",
            "5000000",
        ])
        .expect("UDP-only transport flags must keep parsing");
        assert_eq!(
            args.network_api.min_bandwidth_per_connection,
            Some(2_000_000)
        );
        assert_eq!(args.network_api.streaming_threshold, Some(131_072));
        assert_eq!(args.network_api.ledbat_min_ssthresh, Some(204_800));
        assert_eq!(args.network_api.congestion_control.as_deref(), Some("bbr"));
        assert_eq!(args.network_api.bbr_startup_rate, Some(5_000_000));
    }

    /// The warning must be CALLED from `run_node`, at statement position,
    /// after `set_logger` (`build()` has no subscriber, so an earlier call is
    /// silently lost) and before the node starts.
    #[test]
    fn udp_only_settings_are_reported_after_the_logger_in_run_node() {
        let main_src = include_str!("bin/freenet.rs");
        let run_node = extract_fn_body(
            main_src,
            "fn run_node(config_args: ConfigArgs) -> anyhow::Result<()>",
        );
        let at_statement = |needle: &str| {
            run_node
                .match_indices(needle)
                .find(|(i, _)| {
                    let line_start = run_node[..*i].rfind('\n').map_or(0, |n| n + 1);
                    run_node[line_start..*i].trim().is_empty()
                })
                .map(|(i, _)| i)
                .unwrap_or_else(|| {
                    panic!("run_node does not call `{needle}` at statement position")
                })
        };
        let logger = at_statement("freenet::config::set_logger(");
        let report = at_statement("config.log_udp_only_settings();");
        let node = at_statement("run(config).await");
        assert!(
            logger < report && report < node,
            "log_udp_only_settings must run after set_logger and before the node starts"
        );
        let body = extract_fn_body(
            include_str!("config.rs"),
            "pub fn log_udp_only_settings(&self)",
        );
        assert!(
            body.contains("udp_only_settings_in_use()") && body.contains("tracing::warn!"),
            "log_udp_only_settings no longer warns about the keys it finds"
        );
    }

    /// `--skip-load-from-network` passed on THIS boot exempts the node too,
    /// before the merge restores the flag from the file.
    #[tokio::test]
    async fn local_network_flag_on_this_boot_keeps_persisted_loopback() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let loopback = IpAddr::V6(Ipv6Addr::LOCALHOST);
        boot_network_address(dir.path(), OperationMode::Network, Some(loopback), false).await;

        let mut args = ws_api_test_args(OperationMode::Network, dir.path());
        args.network_api.skip_load_from_network = true;
        let cfg = args
            .build_with_gateways_index(&index_url)
            .await
            .expect("second build should succeed");
        assert_eq!(cfg.network_api.address, loopback);
        assert_eq!(cfg.network_api.dropped_persisted_loopback, None);
    }

    /// A v4-mapped loopback is not a value Local mode ever wrote, so it is an
    /// operator's choice and is kept like any other alias.
    #[tokio::test]
    async fn persisted_v4_mapped_loopback_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let mapped: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        boot_network_address(dir.path(), OperationMode::Network, Some(mapped), false).await;

        let cfg = boot_network_address(dir.path(), OperationMode::Network, None, false).await;
        assert_eq!(cfg.network_api.address, mapped);
        assert_eq!(cfg.network_api.dropped_persisted_loopback, None);
    }

    #[tokio::test]
    async fn persist_total_bandwidth_limit_round_trips_through_config_build() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let mut args = ws_api_test_args(OperationMode::Network, dir.path());
        args.network_api.total_bandwidth_limit = Some(2_000_000);
        let initial = args
            .build_with_gateways_index(&index_url)
            .await
            .expect("initial config build");
        assert_eq!(initial.network_api.total_bandwidth_limit, Some(2_000_000));

        let config_path = initial.config_dir().join("config.toml");

        // Patch to 500 KB/s and verify a fresh boot reads 500 KB/s while
        // preserving unrelated config keys (mode, ws_api port, etc.).
        persist_total_bandwidth_limit(&config_path, Some(500_000)).unwrap();
        let reboot1 = ws_api_test_args(OperationMode::Network, dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("reboot after cap update");
        assert_eq!(reboot1.network_api.total_bandwidth_limit, Some(500_000));
        assert_eq!(reboot1.ws_api.port, initial.ws_api.port);

        // Patch to Unlimited (None) -> writes total_bandwidth_limit = 0 and
        // strips any legacy bandwidth_limit so a fresh peer boot stays
        // Unlimited instead of falling back to the 1 MB/s peer default or
        // reactivating a legacy per-connection cap (#6045).
        let mut with_bw = std::fs::read_to_string(&config_path).unwrap();
        with_bw.push_str("\nbandwidth_limit = 500000\n");
        std::fs::write(&config_path, with_bw).unwrap();
        persist_total_bandwidth_limit(&config_path, None).unwrap();
        let reboot2 = ws_api_test_args(OperationMode::Network, dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("reboot after removing cap");
        assert_eq!(reboot2.network_api.total_bandwidth_limit, Some(0));
        assert_eq!(reboot2.network_api.bandwidth_limit, None);
        assert_eq!(
            reboot2
                .network_api
                .effective_total_bandwidth_limit(false, false),
            None,
            "persisted Unlimited must remain uncapped across restarts"
        );
        assert_eq!(
            reboot2.network_api.transport_bandwidth_limit(false, false),
            None,
            "legacy bandwidth_limit must not reactivate after clicking Unlimited"
        );
        assert_eq!(reboot2.ws_api.port, initial.ws_api.port);

        // Fresh bare peer with no total_bandwidth_limit in config.toml omits the
        // key on disk (never freezing the default), gets the 1 MB/s default for
        // regular peers, and stays uncapped for gateways and hosted nodes.
        let bare_dir = tempfile::tempdir().unwrap();
        let bare = ws_api_test_args(OperationMode::Network, bare_dir.path())
            .build_with_gateways_index(&index_url)
            .await
            .expect("bare peer build");
        assert_eq!(bare.network_api.total_bandwidth_limit, None);
        let bare_toml = std::fs::read_to_string(bare.config_dir().join("config.toml")).unwrap();
        let bare_table: toml::Table = toml::from_str(&bare_toml).unwrap();
        assert!(
            !bare_table.contains_key("total_bandwidth_limit")
                && !bare_table.contains_key("total-bandwidth-limit"),
            "default peer cap must not be frozen into config.toml on first boot"
        );
        assert_eq!(
            bare.network_api
                .effective_total_bandwidth_limit(false, false),
            Some(DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT)
        );
        assert_eq!(
            bare.network_api
                .effective_total_bandwidth_limit(true, false),
            None
        );
        assert_eq!(
            bare.network_api
                .effective_total_bandwidth_limit(false, true),
            None
        );

        // Missing config.toml must error without synthesizing a partial file.
        let missing = dir.path().join("nonexistent_config.toml");
        let err = persist_total_bandwidth_limit(&missing, Some(500_000)).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        assert!(
            !missing.exists(),
            "must never synthesize a partial config.toml"
        );

        // Invalid TOML must fail without clobbering the file.
        let broken = dir.path().join("broken_config.toml");
        std::fs::write(&broken, "not = [valid toml").unwrap();
        let err = persist_total_bandwidth_limit(&broken, Some(500_000)).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(
            std::fs::read_to_string(&broken).unwrap(),
            "not = [valid toml"
        );

        // Values exceeding i64::MAX (TOML integer range) must return InvalidInput.
        let err = persist_total_bandwidth_limit(&config_path, Some(u64::MAX)).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn desktop_tokio_runtime_sizing_caps_workers_and_sets_keep_alive() {
        for (cores, expected_workers, expected_blocking) in [
            (None, 1, 8),
            (Some(0), 1, 4),
            (Some(1), 1, 4),
            (Some(2), 2, 4),
            (Some(3), 3, 6),
            (Some(4), 4, 8),
            (Some(5), 4, 10),
            (Some(8), 4, 16),
            (Some(16), 4, 32),
            (Some(17), 4, 32),
            (Some(20), 4, 32),
            (Some(32), 4, 32),
            (Some(usize::MAX), 4, 32),
        ] {
            let desktop = MemoryProfile::Desktop.tokio_runtime_sizing(cores, None);
            assert_eq!(desktop.worker_threads, expected_workers, "cores={cores:?}");
            assert_eq!(
                desktop.max_blocking_threads, expected_blocking,
                "cores={cores:?}"
            );
            assert_eq!(desktop.thread_keep_alive, Duration::from_secs(60));
            assert!(desktop.is_desktop_profile);
        }

        for (cores, expected_workers, expected_blocking) in [
            (None, 1, 8),
            (Some(0), 1, 4),
            (Some(1), 1, 4),
            (Some(3), 3, 6),
            (Some(4), 4, 8),
            (Some(5), 5, 10),
            (Some(8), 8, 16),
            (Some(16), 16, 32),
            (Some(17), 17, 32),
            (Some(20), 20, 32),
            (Some(usize::MAX), usize::MAX, 32),
        ] {
            let server = MemoryProfile::Server.tokio_runtime_sizing(cores, None);
            assert_eq!(server.worker_threads, expected_workers, "cores={cores:?}");
            assert_eq!(
                server.max_blocking_threads, expected_blocking,
                "cores={cores:?}"
            );
            assert_eq!(server.thread_keep_alive, Duration::from_secs(60));
            assert!(!server.is_desktop_profile);
        }

        // Explicit --max-blocking-threads overrides the default for both profiles
        // (both above and below the default floor), while clamping to
        // `1..=(usize::MAX - worker_threads)` so tokio::runtime::Builder never
        // panics or overflows `max_blocking_threads + worker_threads`.
        for profile in [MemoryProfile::Desktop, MemoryProfile::Server] {
            assert_eq!(
                profile
                    .tokio_runtime_sizing(Some(20), Some(64))
                    .max_blocking_threads,
                64
            );
            assert_eq!(
                profile
                    .tokio_runtime_sizing(Some(20), Some(2))
                    .max_blocking_threads,
                2
            );
            assert_eq!(
                profile
                    .tokio_runtime_sizing(Some(20), Some(0))
                    .max_blocking_threads,
                1
            );
            let maxed = profile.tokio_runtime_sizing(Some(20), Some(usize::MAX));
            assert_eq!(
                maxed.max_blocking_threads,
                usize::MAX - maxed.worker_threads
            );
        }
    }

    /// #6779: the pre-runtime peek reads the file `build()` will read, so a
    /// local node's own `max_blocking_threads` sizes its runtime and the
    /// network service's does not.
    #[test]
    fn runtime_sizing_peek_reads_the_mode_specific_config_file() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("config.toml"),
            "max_blocking_threads = 48\n",
        )
        .unwrap();
        let mut args = ConfigArgs::default();
        args.config_paths.config_dir = Some(dir.path().to_path_buf());
        args.mode = Some(OperationMode::Local);

        // No local file yet: the local node starts from the shared one.
        let seeded = args.tokio_runtime_sizing_for_cores(Some(20));
        assert_eq!(seeded.max_blocking_threads, 48);

        std::fs::write(local_config_toml(dir.path()), "max_blocking_threads = 40\n").unwrap();
        let local = args.tokio_runtime_sizing_for_cores(Some(20));
        assert_eq!(
            local.max_blocking_threads, 40,
            "local mode must peek its own file"
        );

        args.mode = Some(OperationMode::Network);
        let network = args.tokio_runtime_sizing_for_cores(Some(20));
        assert_eq!(
            network.max_blocking_threads, 48,
            "network mode must peek the shared file"
        );

        // Bare `freenet`: the mode comes from the shared file, as in `build()`.
        args.mode = None;
        std::fs::write(
            dir.path().join("config.toml"),
            "mode = \"local\"\nmax_blocking_threads = 48\n",
        )
        .unwrap();
        let modeless = args.tokio_runtime_sizing_for_cores(Some(20));
        assert_eq!(
            modeless.max_blocking_threads, 40,
            "a modeless boot whose shared file says local must peek the local file"
        );
        std::fs::write(
            dir.path().join("config.toml"),
            "mode = \"network\"\nmax_blocking_threads = 48\n",
        )
        .unwrap();
        let modeless_network = args.tokio_runtime_sizing_for_cores(Some(20));
        assert_eq!(
            modeless_network.max_blocking_threads, 48,
            "a modeless boot whose shared file says network must not peek local/"
        );

        // Only `freenet local` has run: no shared file, so a local file that
        // does not name network mode keeps a bare `freenet` local.
        std::fs::remove_file(dir.path().join("config.toml")).unwrap();
        std::fs::write(
            local_config_toml(dir.path()),
            "mode = \"local\"\nmax_blocking_threads = 40\n",
        )
        .unwrap();
        let only_local = args.tokio_runtime_sizing_for_cores(Some(20));
        assert_eq!(
            only_local.max_blocking_threads, 40,
            "with no shared file a modeless boot must use the local file's mode"
        );
    }

    #[test]
    fn config_args_tokio_runtime_sizing_detects_persisted_gateway_and_hosted_roles() {
        let make_args = |dir: &std::path::Path| {
            let mut args = ConfigArgs::default();
            args.config_paths.config_dir = Some(dir.to_path_buf());
            args
        };

        // Default `ConfigArgs` (`config_dir = None` under test/debug) and a
        // nonexistent `config_dir` stay read-only and default to Desktop profile.
        let default_sizing = ConfigArgs::default().tokio_runtime_sizing_for_cores(Some(20));
        assert!(default_sizing.is_desktop_profile);
        assert_eq!(default_sizing.worker_threads, 4);
        assert_eq!(default_sizing.max_blocking_threads, 32);

        let missing_parent = tempfile::tempdir().unwrap();
        let missing_dir = missing_parent.path().join("does-not-exist");
        let missing_sizing = make_args(&missing_dir).tokio_runtime_sizing_for_cores(Some(20));
        assert!(missing_sizing.is_desktop_profile);
        assert_eq!(missing_sizing.worker_threads, 4);
        assert!(
            !missing_dir.exists(),
            "pre-runtime config peek must be strictly read-only"
        );

        // Empty config dir defaults to Desktop profile (4 workers, 32 blocking on 20-core host).
        let empty = tempfile::tempdir().unwrap();
        let sizing = make_args(empty.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 4);
        assert_eq!(sizing.max_blocking_threads, 32);

        // CLI flags take effect directly without needing a config file.
        let mut cli_gw = make_args(empty.path());
        cli_gw.network_api.is_gateway = true;
        let sizing = cli_gw.tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);

        let mut cli_hosted = make_args(empty.path());
        cli_hosted.ws_api.hosted_mode = Some(true);
        cli_hosted.max_blocking_threads = Some(64);
        let sizing = cli_hosted.tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);
        assert_eq!(sizing.max_blocking_threads, 64);

        // Desktop peer (`!is_gateway && !hosted_mode`) inherits persisted
        // `max_blocking_threads` while keeping Desktop worker capping.
        let desktop_blocking = tempfile::tempdir().unwrap();
        std::fs::write(
            desktop_blocking.path().join("config.toml"),
            "max_blocking_threads = 48\n",
        )
        .unwrap();
        let sizing = make_args(desktop_blocking.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 4);
        assert_eq!(sizing.max_blocking_threads, 48);

        // CLI-specified Server role (`--is-gateway` or `--hosted-mode`) with
        // unset `max_blocking_threads` still peeks persisted `max_blocking_threads`
        // (exercises the `needs_blocking_peek` branch when `needs_role_peek` is false).
        let mut cli_gw_peek = make_args(desktop_blocking.path());
        cli_gw_peek.network_api.is_gateway = true;
        let sizing = cli_gw_peek.tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);
        assert_eq!(sizing.max_blocking_threads, 48);

        let mut cli_hosted_peek = make_args(desktop_blocking.path());
        cli_hosted_peek.ws_api.hosted_mode = Some(true);
        let sizing = cli_hosted_peek.tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);
        assert_eq!(sizing.max_blocking_threads, 48);

        // Persisted `is_gateway = true` and `max_blocking_threads` are honored.
        let gw_toml = tempfile::tempdir().unwrap();
        std::fs::write(
            gw_toml.path().join("config.toml"),
            "is_gateway = true\nmax_blocking_threads = 64\n",
        )
        .unwrap();
        let sizing = make_args(gw_toml.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);
        assert_eq!(sizing.max_blocking_threads, 64);

        // CLI `--max-blocking-threads` overrides persisted `max_blocking_threads`,
        // and CLI `--hosted-mode false` does not undo persisted `is_gateway = true`.
        let mut gw_with_cli = make_args(gw_toml.path());
        gw_with_cli.ws_api.hosted_mode = Some(false);
        gw_with_cli.max_blocking_threads = Some(12);
        let sizing = gw_with_cli.tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);
        assert_eq!(sizing.max_blocking_threads, 12);

        // Persisted kebab-case `is-gateway = true` and `max-blocking-threads` also work.
        let gw_kebab = tempfile::tempdir().unwrap();
        std::fs::write(
            gw_kebab.path().join("config.toml"),
            "is-gateway = true\nmax-blocking-threads = 48\n",
        )
        .unwrap();
        let sizing = make_args(gw_kebab.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);
        assert_eq!(sizing.max_blocking_threads, 48);

        // Duplicate spellings follow CONFIG_KEY_SPELLINGS winner order (`is_gateway`
        // and `max_blocking_threads` win over kebab-case aliases in TOML and JSON).
        let gw_dup = tempfile::tempdir().unwrap();
        std::fs::write(
            gw_dup.path().join("config.toml"),
            "is_gateway = false\nis-gateway = true\nmax_blocking_threads = 24\nmax-blocking-threads = 64\n",
        )
        .unwrap();
        let sizing = make_args(gw_dup.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 4);
        assert_eq!(sizing.max_blocking_threads, 24);

        let json_dup = tempfile::tempdir().unwrap();
        std::fs::write(
            json_dup.path().join("config.json"),
            r#"{"is_gateway":false,"is-gateway":true,"max_blocking_threads":24,"max-blocking-threads":64}"#,
        )
        .unwrap();
        let sizing = make_args(json_dup.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 4);
        assert_eq!(sizing.max_blocking_threads, 24);

        // Persisted boundary values: 0 clamps safely to 1; negative falls back to default.
        let zero_blocking = tempfile::tempdir().unwrap();
        std::fs::write(
            zero_blocking.path().join("config.toml"),
            "max_blocking_threads = 0\n",
        )
        .unwrap();
        let sizing = make_args(zero_blocking.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert_eq!(sizing.max_blocking_threads, 1);

        let neg_blocking = tempfile::tempdir().unwrap();
        std::fs::write(
            neg_blocking.path().join("config.toml"),
            "max_blocking_threads = -5\n",
        )
        .unwrap();
        let sizing = make_args(neg_blocking.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert_eq!(sizing.max_blocking_threads, 32);

        // Persisted `hosted-mode = true` switches to Server profile (in both TOML
        // and JSON), unless CLI explicitly overrides `--hosted-mode false`.
        let hosted = tempfile::tempdir().unwrap();
        std::fs::write(hosted.path().join("config.toml"), "hosted-mode = true\n").unwrap();
        let sizing = make_args(hosted.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);

        let mut cli_off = make_args(hosted.path());
        cli_off.ws_api.hosted_mode = Some(false);
        let sizing = cli_off.tokio_runtime_sizing_for_cores(Some(20));
        assert!(sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 4);

        let hosted_json = tempfile::tempdir().unwrap();
        std::fs::write(
            hosted_json.path().join("config.json"),
            r#"{"hosted-mode":true}"#,
        )
        .unwrap();
        let sizing = make_args(hosted_json.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);

        // `config.json` fallback works, null primary spellings fall back to aliases
        // (#5124), and `config.toml` wins when both exist.
        let json_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            json_dir.path().join("config.json"),
            r#"{"is_gateway":null,"is-gateway":true,"max_blocking_threads":null,"max-blocking-threads":48}"#,
        )
        .unwrap();
        let sizing = make_args(json_dir.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);
        assert_eq!(sizing.max_blocking_threads, 48);

        std::fs::write(json_dir.path().join("config.toml"), "is_gateway = false\n").unwrap();
        let sizing = make_args(json_dir.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 4);
        assert_eq!(sizing.max_blocking_threads, 32);

        // Fallback `config*.toml` (when no exact `config.toml` or `config.json` exists)
        // matches `read_config_with_meta`.
        let fuzzy_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            fuzzy_dir.path().join("config.gateway.toml"),
            "is_gateway = true\nmax_blocking_threads = 40\n",
        )
        .unwrap();
        let sizing = make_args(fuzzy_dir.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(!sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 20);
        assert_eq!(sizing.max_blocking_threads, 40);

        // Malformed TOML and JSON must not panic during pre-runtime peek.
        let broken_toml = tempfile::tempdir().unwrap();
        std::fs::write(broken_toml.path().join("config.toml"), "not = [valid").unwrap();
        let sizing = make_args(broken_toml.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 4);

        let broken_json = tempfile::tempdir().unwrap();
        std::fs::write(broken_json.path().join("config.json"), "{not valid json").unwrap();
        let sizing = make_args(broken_json.path()).tokio_runtime_sizing_for_cores(Some(20));
        assert!(sizing.is_desktop_profile);
        assert_eq!(sizing.worker_threads, 4);
    }

    // #6675: settings the node wrote as defaults must not read back as choices.

    fn written_table(cfg: &Config) -> toml::Table {
        let text = std::fs::read_to_string(cfg.config_dir().join("config.toml")).unwrap();
        toml::from_str(&text).unwrap()
    }

    fn write_table(cfg: &Config, table: &toml::Table) {
        std::fs::write(
            cfg.config_dir().join("config.toml"),
            toml::to_string(table).unwrap(),
        )
        .unwrap();
    }

    /// config.toml as every release before `PRESENCE_CONFIG_FORMAT` wrote it:
    /// every setting, and no `config-format`.
    fn released_file(cfg: &Config) -> toml::Table {
        let mut table = toml::Table::try_from(cfg).unwrap();
        table.remove(CONFIG_FORMAT_KEY);
        // Releases through 0.2.174 had one 32 GiB disk default on every
        // profile, wrote it, and left `max-hosting-storage` out at that
        // default. Where this build resolved the desktop default, a released
        // file holds theirs instead; writing 5 GiB there would model an
        // operator who chose 5 GiB, which is kept as a choice.
        let desktop_default =
            toml::Value::Integer(crate::ring::DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES as i64);
        if table.get("max-hosting-disk") == Some(&desktop_default) {
            table.insert(
                "max-hosting-disk".into(),
                toml::Value::Integer(crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES as i64),
            );
            if table.get("max-hosting-storage") == Some(&desktop_default) {
                table.remove("max-hosting-storage");
            }
        }
        let legacy_default =
            toml::Value::Integer(crate::ring::LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES as i64);
        if table.get("max-hosting-storage") == Some(&legacy_default) {
            table.remove("max-hosting-storage");
        }
        table
    }

    async fn rebuild(args: ConfigArgs, index_url: &str) -> Config {
        args.build_with_gateways_index(index_url)
            .await
            .expect("config build")
    }

    /// The bug: `build` wrote every default into config.toml, and the next
    /// start read it back as the operator's choice, so a release changing a
    /// default never reached a node that had started once.
    #[tokio::test]
    async fn a_fresh_node_does_not_write_its_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let cfg = rebuild(
            ws_api_test_args(OperationMode::Network, dir.path()),
            &index_url,
        )
        .await;
        let table = written_table(&cfg);
        for key in [
            "transient-budget",
            "congestion-control",
            "min-number-of-connections",
            "max-number-of-connections",
        ] {
            assert!(
                !table.contains_key(key),
                "`{key}` holds its default, so writing it would freeze it"
            );
        }
        assert_eq!(
            table.get(CONFIG_FORMAT_KEY),
            Some(&toml::Value::Integer(i64::from(CONFIG_FORMAT)))
        );
    }

    /// A setting in a file of the current format is a choice, whatever its
    /// value, and is written back.
    #[tokio::test]
    async fn a_setting_in_the_file_is_kept_as_a_choice() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let args = || ws_api_test_args(OperationMode::Network, dir.path());
        let first = rebuild(args(), &index_url).await;
        let default_budget = first.network_api.transient_budget as i64;

        let mut table = written_table(&first);
        table.insert("transient-budget".into(), toml::Value::Integer(4321));
        write_table(&first, &table);
        let second = rebuild(args(), &index_url).await;
        assert_eq!(second.network_api.transient_budget, 4321);
        assert_eq!(
            written_table(&second).get("transient-budget"),
            Some(&toml::Value::Integer(4321))
        );

        // Equal to today's default, it is still a choice: writing a value is
        // how an operator pins it against a later default change.
        let mut table = written_table(&second);
        table.insert(
            "transient-budget".into(),
            toml::Value::Integer(default_budget),
        );
        write_table(&second, &table);
        let third = rebuild(args(), &index_url).await;
        assert_eq!(
            written_table(&third).get("transient-budget"),
            Some(&toml::Value::Integer(default_budget))
        );
    }

    /// Every config.toml a released node wrote holds every setting. Its first
    /// rewrite drops the ones holding today's default, so they follow later
    /// default changes, and keeps the rest. HostFat's file held
    /// `transport-quic = "shadow"`; no release writes that key unless given a
    /// value, so it is kept.
    #[tokio::test]
    async fn a_file_from_an_earlier_release_is_migrated_on_its_first_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let args = || ws_api_test_args(OperationMode::Network, dir.path());
        let first = rebuild(args(), &index_url).await;
        let mut legacy = released_file(&first);
        assert!(legacy.contains_key("transient-budget"), "premise");
        legacy.insert(
            "transport-quic".into(),
            toml::Value::String("shadow".into()),
        );
        legacy.insert("streaming-threshold".into(), toml::Value::Integer(12345));
        write_table(&first, &legacy);

        let migrated = rebuild(args(), &index_url).await;
        assert_eq!(
            migrated.network_api.transport_quic.as_deref(),
            Some("shadow")
        );
        assert_eq!(migrated.network_api.streaming_threshold, 12345);
        assert_eq!(
            migrated.network_api.transient_budget,
            first.network_api.transient_budget
        );
        let table = written_table(&migrated);
        assert!(!table.contains_key("transient-budget"));
        assert!(!table.contains_key("congestion-control"));
        assert_eq!(
            table.get("transport-quic"),
            Some(&toml::Value::String("shadow".into()))
        );
        assert_eq!(
            table.get("streaming-threshold"),
            Some(&toml::Value::Integer(12345))
        );
        assert_eq!(
            table.get(CONFIG_FORMAT_KEY),
            Some(&toml::Value::Integer(i64::from(CONFIG_FORMAT)))
        );
    }

    /// A released gateway wrote `max-number-of-connections = 200`, its role's
    /// default, which migrates away. One holding 64, the PEER default, was set
    /// by someone, so the migration must judge it against the gateway default
    /// and keep it.
    #[tokio::test]
    async fn a_role_dependent_default_is_judged_against_the_role() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let args = || {
            let mut args = ws_api_test_args(OperationMode::Network, dir.path());
            args.network_api.is_gateway = true;
            args
        };
        let first = rebuild(args(), &index_url).await;
        let legacy = released_file(&first);
        assert_eq!(
            legacy.get("max-number-of-connections"),
            Some(&toml::Value::Integer(
                DEFAULT_GATEWAY_MAX_CONNECTIONS as i64
            ))
        );
        write_table(&first, &legacy);
        let second = rebuild(args(), &index_url).await;
        assert_eq!(
            second.network_api.max_connections,
            DEFAULT_GATEWAY_MAX_CONNECTIONS
        );
        assert!(!written_table(&second).contains_key("max-number-of-connections"));

        let mut legacy = released_file(&second);
        legacy.insert(
            "max-number-of-connections".into(),
            toml::Value::Integer(DEFAULT_MAX_CONNECTIONS as i64),
        );
        write_table(&second, &legacy);
        let third = rebuild(args(), &index_url).await;
        assert_eq!(third.network_api.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(
            written_table(&third).get("max-number-of-connections"),
            Some(&toml::Value::Integer(DEFAULT_MAX_CONNECTIONS as i64))
        );
    }

    /// Settings a fresh node in these tests writes although nobody chose them,
    /// with why. Any other written setting, unless the file needs it to parse,
    /// is a default the node froze (#6675).
    const WRITTEN_WITHOUT_A_CHOICE: &[(&str, &str)] = &[
        (
            "network-port",
            "chosen at random on the first start and kept, so the node's \
             address (and any NAT mapping to it) stays the same",
        ),
        (
            "telemetry-enabled",
            "written in the opt-in flip release so crash-loop rollback to a \
             previous binary whose default is true does not re-enable telemetry (#6516)",
        ),
        (
            "transport_keypair",
            "derived from the data directory; it points at this node's own key file",
        ),
        (
            "cipher",
            "derived from the data directory; it points at this node's own cipher file",
        ),
        ("log_dir", "derived from where the node was started"),
        ("wasmtime_cache_dir", "derived from the data directory"),
        // The three below are set on this test's command line, so they are
        // choices, not defaults.
        ("public_network_address", "set by the test's command line"),
        ("public_port", "set by the test's command line"),
        (
            "hosted-mode",
            "set by the test's command line for the hosted role",
        ),
    ];

    /// Discovers settings a fresh node writes although they hold a default,
    /// for each role. A new setting whose default is neither its serde default
    /// nor listed in `resolved_defaults` fails here.
    #[tokio::test]
    async fn a_fresh_node_writes_only_required_and_derived_settings() {
        let (_server, index_url) = empty_gateways_index_server();
        let mut frozen = Vec::new();
        for (role, is_gateway, hosted) in [
            ("peer", false, None),
            ("gateway", true, None),
            ("hosted", false, Some(true)),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut args = ws_api_test_args(OperationMode::Network, dir.path());
            args.network_api.is_gateway = is_gateway;
            args.ws_api.hosted_mode = hosted;
            let cfg = rebuild(args, &index_url).await;
            let table = written_table(&cfg);
            // Without these, every key could be skipped below as "required"
            // because the table did not parse at all.
            let _: Config = toml::Value::Table(table.clone())
                .try_into()
                .unwrap_or_else(|e| panic!("{role}: the written file must parse: {e}"));
            assert!(table.contains_key("mode"), "{role}: {table:?}");
            for key in table.keys() {
                if key == CONFIG_FORMAT_KEY
                    || WRITTEN_WITHOUT_A_CHOICE.iter().any(|(k, _)| k == key)
                    || serde_default(&table, key).is_none()
                    || (key == "is_gateway" && is_gateway)
                {
                    continue;
                }
                frozen.push(format!("{role}: {key} = {}", table[key]));
            }
        }
        assert!(
            frozen.is_empty(),
            "a fresh node wrote these settings although nobody chose them:\n{}",
            frozen.join("\n")
        );
    }

    /// Leaving a default out of the file must resolve the value it would have
    /// held: a fresh node and its first restart resolve the same config and
    /// write the same file. A merge line that takes the serde default for an
    /// absent key where `build` resolves something else fails here.
    #[tokio::test]
    async fn a_restart_changes_nothing() {
        let (_server, index_url) = empty_gateways_index_server();
        for (is_gateway, hosted) in [(false, None), (true, None), (false, Some(true))] {
            let dir = tempfile::tempdir().unwrap();
            let args = || {
                let mut args = ws_api_test_args(OperationMode::Network, dir.path());
                args.network_api.is_gateway = is_gateway;
                args.ws_api.hosted_mode = hosted;
                args
            };
            let first = rebuild(args(), &index_url).await;
            let path = first.config_dir().join("config.toml");
            let first_text = std::fs::read_to_string(&path).unwrap();
            let second = rebuild(args(), &index_url).await;
            assert_eq!(
                toml::to_string(&second).unwrap(),
                toml::to_string(&first).unwrap(),
                "gateway={is_gateway} hosted={hosted:?}"
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), first_text);
        }
    }

    /// Crash-loop rollback restores an earlier release. It must parse the
    /// file (every left-out setting takes its default), and its rewrite, which
    /// writes every setting and drops `config-format`, must migrate back to the
    /// same config and file on the next upgrade.
    #[tokio::test]
    async fn a_rollback_rewrite_migrates_back() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let args = || ws_api_test_args(OperationMode::Network, dir.path());
        let first = rebuild(args(), &index_url).await;
        let path = first.config_dir().join("config.toml");
        let text = std::fs::read_to_string(&path).unwrap();
        let _: Config = toml::from_str(&text).expect("a file without its defaults must parse");
        // An older release resolves the left-out settings to the same defaults
        // (none changed between the two here) and writes all of them.
        write_table(&first, &released_file(&first));

        let upgraded = rebuild(args(), &index_url).await;
        assert_eq!(
            toml::to_string(&upgraded).unwrap(),
            toml::to_string(&first).unwrap()
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    }

    /// A migration in `build` that replaces a released file's value with
    /// today's default must not write that default back as a choice, or the
    /// migration itself freezes it (#6675). A peer's pre-0.2.169 default of 200
    /// connections is the case here.
    #[tokio::test]
    async fn a_value_a_migration_replaced_is_not_written_back() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let args = || ws_api_test_args(OperationMode::Network, dir.path());
        let first = rebuild(args(), &index_url).await;
        let mut legacy = released_file(&first);
        legacy.insert(
            "max-number-of-connections".into(),
            toml::Value::Integer(LEGACY_DEFAULT_MAX_CONNECTIONS as i64),
        );
        write_table(&first, &legacy);
        let migrated = rebuild(args(), &index_url).await;
        assert_eq!(
            migrated.network_api.max_connections,
            DEFAULT_MAX_CONNECTIONS
        );
        assert!(!written_table(&migrated).contains_key("max-number-of-connections"));

        // In a file of the current format, the node writes no default, so the
        // same 200 is the operator's choice and stays.
        let mut table = written_table(&migrated);
        table.insert(
            "max-number-of-connections".into(),
            toml::Value::Integer(LEGACY_DEFAULT_MAX_CONNECTIONS as i64),
        );
        write_table(&migrated, &table);
        let chosen = rebuild(args(), &index_url).await;
        assert_eq!(
            chosen.network_api.max_connections,
            LEGACY_DEFAULT_MAX_CONNECTIONS
        );
        assert_eq!(
            written_table(&chosen).get("max-number-of-connections"),
            Some(&toml::Value::Integer(LEGACY_DEFAULT_MAX_CONNECTIONS as i64))
        );
    }

    /// A released peer's file judged on a start that makes the node a gateway:
    /// its peer default of 64 is a default for the role that wrote it, so the
    /// node takes the gateway default and writes neither.
    #[tokio::test]
    async fn a_released_peer_file_started_as_a_gateway_takes_the_gateway_default() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let first = rebuild(
            ws_api_test_args(OperationMode::Network, dir.path()),
            &index_url,
        )
        .await;
        let legacy = released_file(&first);
        assert_eq!(
            legacy.get("max-number-of-connections"),
            Some(&toml::Value::Integer(DEFAULT_MAX_CONNECTIONS as i64)),
            "premise"
        );
        write_table(&first, &legacy);
        let mut args = ws_api_test_args(OperationMode::Network, dir.path());
        args.network_api.is_gateway = true;
        let gateway = rebuild(args, &index_url).await;
        assert_eq!(
            gateway.network_api.max_connections,
            DEFAULT_GATEWAY_MAX_CONNECTIONS
        );
        assert!(!written_table(&gateway).contains_key("max-number-of-connections"));
    }

    /// A flag set to today's default is not written, so the node follows a
    /// later default change like any setting nobody chose.
    #[tokio::test]
    async fn a_flag_equal_to_the_default_is_not_written() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let mut args = ws_api_test_args(OperationMode::Network, dir.path());
        args.network_api.min_connections = Some(DEFAULT_MIN_CONNECTIONS);
        let cfg = rebuild(args, &index_url).await;
        assert!(!written_table(&cfg).contains_key("min-number-of-connections"));

        let mut args = ws_api_test_args(OperationMode::Network, dir.path());
        args.network_api.min_connections = Some(DEFAULT_MIN_CONNECTIONS + 1);
        let cfg = rebuild(args, &index_url).await;
        assert_eq!(
            written_table(&cfg).get("min-number-of-connections"),
            Some(&toml::Value::Integer(DEFAULT_MIN_CONNECTIONS as i64 + 1))
        );
    }

    /// The settings a file must hold to parse. A release that gives one of
    /// them a default stops writing it, and a crash-loop rollback to the
    /// release before then cannot parse the file and stays down. Change this
    /// list only after checking every release rollback can restore.
    #[tokio::test]
    async fn the_settings_a_file_needs_to_parse_stay_the_same() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let cfg = rebuild(
            ws_api_test_args(OperationMode::Network, dir.path()),
            &index_url,
        )
        .await;
        let table = released_file(&cfg);
        let mut required: Vec<&str> = table
            .keys()
            .filter(|key| serde_default(&table, key).is_none())
            .map(String::as_str)
            .collect();
        required.sort_unstable();
        assert_eq!(
            required,
            [
                "config_dir",
                "contracts_dir",
                "data_dir",
                "db_dir",
                "delegates_dir",
                "event_log",
                "is_gateway",
                "log_level",
                "mode",
                "secrets_dir",
            ]
        );
    }

    /// config.toml as v0.2.174 wrote it for a gateway, captured from the
    /// released binary (paths and ports are replaced by the test's own). It
    /// holds every default, including `compile-isolation = "off"`.
    const V0_2_174_GATEWAY_CONFIG: &str = r#"
mode = "network"
network-address = "127.0.0.1"
event_loop_channel_capacity = 2048
transient-budget = 2048
transient-ttl-secs = 30
min-number-of-connections = 25
max-number-of-connections = 200
streaming-threshold = 65536
ledbat-min-ssthresh = 102400
congestion-control = "fixedrate"
skip_load_from_network = true
ws-api-address = "::1"
ws-api-port = 37611
token-ttl-seconds = 86400
token-cleanup-interval-seconds = 300
allowed-host = []
allowed-source-cidrs = []
hosted-mode = false
per-user-op-rate-limit = 10
per-user-op-burst = 500
per-user-export-min-interval-secs = 10
hosted-max-active-users = 0
custom-domain-targets = []
identity-handoff-origins = []
log_level = "info"
is_gateway = true
hosting-disk-pct = 0.5
hosting-mem-share = 0.125
per-user-secret-quota = 4194304
per-user-inactive-ttl = 2592000
inactive-user-sweep-interval = 3600
compile-isolation = "off"
telemetry-enabled = true
telemetry-endpoint = "http://telemetry.freenet.org:4318"
transport-snapshot-interval-secs = 30
reference-ping-enabled = false
iface-tx-enabled = false
otel-telemetry-enabled = false
otel-auth-mode = "disabled"
shutdown-drain-secs = 30
"#;

    #[tokio::test]
    async fn a_file_written_by_v0_2_174_is_migrated() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let args = || ws_api_test_args(OperationMode::Network, dir.path());
        let first = rebuild(args(), &index_url).await;
        let mut released: toml::Table = toml::from_str(V0_2_174_GATEWAY_CONFIG).unwrap();
        // This node's own paths, port and addresses, which the capture's
        // machine-specific ones stood in for.
        let own = released_file(&first);
        for key in [
            "network-port",
            "public_network_address",
            "public_port",
            "transport_keypair",
            "cipher",
            "contracts_dir",
            "delegates_dir",
            "secrets_dir",
            "db_dir",
            "event_log",
            "data_dir",
            "config_dir",
            "log_dir",
            "wasmtime_cache_dir",
        ] {
            if let Some(value) = own.get(key) {
                released.insert(key.into(), value.clone());
            }
        }
        write_table(&first, &released);

        let migrated = rebuild(args(), &index_url).await;
        assert!(migrated.is_gateway);
        assert!(migrated.compile_isolation_legacy_off);
        assert_eq!(migrated.compile_isolation, None);
        let table = written_table(&migrated);
        assert_eq!(
            table.get(CONFIG_FORMAT_KEY),
            Some(&toml::Value::Integer(i64::from(CONFIG_FORMAT)))
        );
        for key in [
            "compile-isolation",
            "transient-budget",
            "congestion-control",
            "min-number-of-connections",
            "max-number-of-connections",
            "streaming-threshold",
            "telemetry-endpoint",
            "hosted-mode",
            "shutdown-drain-secs",
            "otel-auth-mode",
        ] {
            assert!(
                !table.contains_key(key),
                "`{key}` held v0.2.174's default and must not be written back"
            );
        }
        // (`ws-api-port` is not here: `ConfigArgs::default()` sets it as if
        // from the command line, which outranks the file.)
        for key in ["is_gateway", "network-address"] {
            assert!(table.contains_key(key), "`{key}` was set, so it stays");
        }
        let path = migrated.config_dir().join("config.toml");
        let text = std::fs::read_to_string(&path).unwrap();
        let again = rebuild(args(), &index_url).await;
        assert!(!again.compile_isolation_legacy_off);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    }

    /// Simulations set the streaming threshold to `usize::MAX`, which TOML's
    /// integers cannot hold. `build` must still succeed, writing the whole
    /// config as before format 3, rather than fail every simulated node.
    #[tokio::test]
    async fn a_setting_above_the_toml_integer_range_does_not_fail_the_build() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let mut args = ws_api_test_args(OperationMode::Network, dir.path());
        args.network_api.streaming_threshold = Some(usize::MAX);
        args.compile_isolation = Some(CompileIsolationMode::Off);
        let cfg = rebuild(args, &index_url).await;
        assert_eq!(cfg.network_api.streaming_threshold, usize::MAX);
        // The whole config is written, labelled as format 2: below the
        // presence format, but not format 1, whose `off` reads as a default.
        let text = std::fs::read_to_string(cfg.config_dir().join("config.toml")).unwrap();
        assert!(text.contains(&format!("{CONFIG_FORMAT_KEY} = 2")), "{text}");
        assert!(text.contains(r#"compile-isolation = "off""#), "{text}");
        assert!(text.contains("transient-budget"), "every setting: {text}");
    }

    /// In a file of the presence format a value the merge used to treat as an
    /// old written default is a choice, because the node writes no defaults
    /// there (#6675).
    #[tokio::test]
    async fn an_old_default_value_in_a_current_file_is_a_choice() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let args = || ws_api_test_args(OperationMode::Network, dir.path());
        let first = rebuild(args(), &index_url).await;
        let old_cache: usize = 1_610_612_736;
        let mut table = written_table(&first);
        table.insert(
            "telemetry-endpoint".into(),
            LEGACY_TELEMETRY_ENDPOINT.into(),
        );
        table.insert(
            "module-cache-budget-bytes".into(),
            toml::Value::Integer(old_cache as i64),
        );
        write_table(&first, &table);
        let chosen = rebuild(args(), &index_url).await;
        assert_eq!(chosen.telemetry.endpoint, LEGACY_TELEMETRY_ENDPOINT);
        assert_eq!(chosen.module_cache_budget_bytes, old_cache);

        // The same values in a released file are its old defaults.
        let mut legacy = written_table(&chosen);
        legacy.remove(CONFIG_FORMAT_KEY);
        write_table(&chosen, &legacy);
        let migrated = rebuild(args(), &index_url).await;
        assert_eq!(migrated.telemetry.endpoint, DEFAULT_TELEMETRY_ENDPOINT);
        assert_ne!(migrated.module_cache_budget_bytes, old_cache);
        let written = written_table(&migrated);
        assert!(!written.contains_key("telemetry-endpoint"), "{written:?}");
        assert!(
            !written.contains_key("module-cache-budget-bytes"),
            "{written:?}"
        );
    }

    /// The dashboard saves the bandwidth limit into the file, which makes it a
    /// choice even when it equals the default.
    #[tokio::test]
    async fn a_bandwidth_limit_saved_from_the_dashboard_is_a_choice() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let args = || ws_api_test_args(OperationMode::Network, dir.path());
        let first = rebuild(args(), &index_url).await;
        let path = first.config_dir().join("config.toml");
        let default_limit = DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT;
        assert!(!written_table(&first).contains_key("total_bandwidth_limit"));

        persist_total_bandwidth_limit(&path, Some(default_limit as u64)).unwrap();
        let second = rebuild(args(), &index_url).await;
        assert_eq!(
            second.network_api.total_bandwidth_limit,
            Some(default_limit)
        );
        assert!(written_table(&second).contains_key("total_bandwidth_limit"));
    }

    /// #6516: default telemetry is off, default endpoint is HTTPS, and the flip
    /// release always writes `telemetry-enabled` to config.toml while omitting
    /// the default `telemetry-endpoint`.
    #[tokio::test]
    async fn telemetry_defaults_off_and_uses_https_endpoint() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let cfg = rebuild(
            ws_api_test_args(OperationMode::Network, dir.path()),
            &index_url,
        )
        .await;
        assert!(!cfg.telemetry.enabled, "telemetry must default to off");
        assert_eq!(cfg.telemetry.endpoint, "https://telemetry.freenet.org");

        let table = written_table(&cfg);
        assert_eq!(
            table.get("telemetry-enabled"),
            Some(&toml::Value::Boolean(false)),
            "flip release must always write telemetry-enabled = false for rollback safety: {table:?}"
        );
        assert!(
            !table.contains_key("telemetry-endpoint"),
            "fresh node must not write default telemetry-endpoint: {table:?}"
        );
    }

    /// #6516 rollback safety: if a node on the flip release rolls back to the
    /// previous release (whose default for `telemetry-enabled` is `true`), the
    /// written `telemetry-enabled = false` in `config.toml` keeps telemetry off.
    #[tokio::test]
    async fn rollback_after_flip_keeps_telemetry_off() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let cfg = rebuild(
            ws_api_test_args(OperationMode::Network, dir.path()),
            &index_url,
        )
        .await;
        assert!(!cfg.telemetry.enabled);

        let raw = std::fs::read_to_string(cfg.config_dir().join("config.toml")).unwrap();
        let table: toml::Table = toml::from_str(&raw).unwrap();
        let file_val = table
            .get("telemetry-enabled")
            .and_then(toml::Value::as_bool);
        assert_eq!(
            file_val,
            Some(false),
            "config.toml must explicitly record telemetry-enabled = false so a pre-flip binary keeps it off:
{raw}"
        );
        // Simulate a rolled-back 0.2.177 binary whose default is `true`.
        assert!(
            !resolve_telemetry_enabled(None, file_val, true),
            "rolled-back pre-flip binary must stay opted out"
        );
    }

    /// #6516 HTTPS endpoint migration: pre-format-3 files carrying either old
    /// plain-HTTP default re-derive to HTTPS and drop the key, while a format-3
    /// file with an explicit plain-HTTP endpoint keeps the operator's choice.
    #[tokio::test]
    async fn legacy_http_telemetry_endpoint_re_derives_to_https_but_format3_explicit_survives() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let args = || ws_api_test_args(OperationMode::Network, dir.path());
        let first = rebuild(args(), &index_url).await;

        let old_http = "http://telemetry.freenet.org:4318";
        let old_nova = "http://nova.locut.us:4318";

        // Format-3 file with explicit plain-HTTP endpoint -> kept.
        let mut f3 = written_table(&first);
        f3.insert("telemetry-endpoint".into(), old_http.into());
        write_table(&first, &f3);
        let kept = rebuild(args(), &index_url).await;
        assert_eq!(kept.telemetry.endpoint, old_http);
        assert_eq!(
            written_table(&kept)
                .get("telemetry-endpoint")
                .and_then(toml::Value::as_str),
            Some(old_http),
        );

        // Pre-format-3 file with either old plain-HTTP default -> re-derives to HTTPS and drops key.
        for legacy_ep in [old_http, old_nova] {
            let mut legacy = written_table(&first);
            legacy.remove(CONFIG_FORMAT_KEY);
            legacy.insert("telemetry-endpoint".into(), legacy_ep.into());
            write_table(&first, &legacy);
            let migrated = rebuild(args(), &index_url).await;
            assert_eq!(
                migrated.telemetry.endpoint, "https://telemetry.freenet.org",
                "pre-format-3 {legacy_ep} must migrate to HTTPS"
            );
            assert!(
                !written_table(&migrated).contains_key("telemetry-endpoint"),
                "re-derived HTTPS default must not be written back for {legacy_ep}"
            );
        }

        // CLI endpoint always wins.
        let mut cli = args();
        cli.telemetry.endpoint = Some("http://custom.example.invalid:4318".into());
        let over = rebuild(cli, &index_url).await;
        assert_eq!(
            over.telemetry.endpoint,
            "http://custom.example.invalid:4318"
        );
    }

    /// #6516: installer writes `telemetry-preference.toml` before first boot;
    /// the first Network boot consumes it into `config.toml` and deletes it.
    #[tokio::test]
    async fn pending_installer_telemetry_preference_is_consumed_on_first_boot() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        persist_telemetry_preference(dir.path(), true, true).unwrap();
        let pending = dir.path().join(TELEMETRY_PREFERENCE_FILE);
        assert!(
            pending.exists(),
            "fresh install writes telemetry-preference.toml"
        );

        let cfg = rebuild(
            ws_api_test_args(OperationMode::Network, dir.path()),
            &index_url,
        )
        .await;
        assert!(
            cfg.telemetry.enabled,
            "first boot must apply installer opt-in"
        );
        assert!(
            cfg.telemetry.prompted,
            "first boot must record prompted=true"
        );
        assert!(
            !pending.exists(),
            "telemetry-preference.toml must be removed after consumption"
        );

        let table = written_table(&cfg);
        assert_eq!(
            table.get("telemetry-enabled"),
            Some(&toml::Value::Boolean(true))
        );
        assert_eq!(
            table.get("telemetry-prompted"),
            Some(&toml::Value::Boolean(true))
        );

        // Calling persist_telemetry_preference when config.toml exists patches it in place.
        persist_telemetry_preference(dir.path(), false, true).unwrap();
        assert!(
            !pending.exists(),
            "must patch config.toml, not recreate pending file"
        );
        let second = rebuild(
            ws_api_test_args(OperationMode::Network, dir.path()),
            &index_url,
        )
        .await;
        assert!(!second.telemetry.enabled);
        assert!(second.telemetry.prompted);
    }

    /// Regression test (code-first/testing/skeptical blocking #1): upgrading from
    /// a pre-format-3 `config.toml` via the installer and answering yes must keep
    /// telemetry enabled on the next boot instead of stripping `true` as a stale default.
    #[tokio::test]
    async fn legacy_config_installer_opt_in_is_preserved() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();
        let first = rebuild(
            ws_api_test_args(OperationMode::Network, dir.path()),
            &index_url,
        )
        .await;
        // Simulate a pre-format-3 config.toml (no config-format key, telemetry-enabled = true).
        let mut legacy = written_table(&first);
        legacy.remove(CONFIG_FORMAT_KEY);
        legacy.insert("telemetry-enabled".into(), toml::Value::Boolean(true));
        legacy.insert(
            "telemetry-endpoint".into(),
            "http://custom-legacy.example.invalid:4318".into(),
        );
        write_table(&first, &legacy);

        assert!(!is_telemetry_prompted(dir.path()));
        persist_telemetry_preference(dir.path(), true, true).unwrap();
        assert!(is_telemetry_prompted(dir.path()));

        let upgraded = rebuild(
            ws_api_test_args(OperationMode::Network, dir.path()),
            &index_url,
        )
        .await;
        assert!(
            upgraded.telemetry.enabled,
            "installer opt-in on pre-format-3 config must survive upgrade"
        );
        assert!(upgraded.telemetry.prompted);
        assert_eq!(
            upgraded.telemetry.endpoint, "http://custom-legacy.example.invalid:4318",
            "custom endpoint in pre-format-3 config must survive migration"
        );
    }

    /// Edge cases for `persist_telemetry_preference` and `telemetry-preference.toml`.
    #[tokio::test]
    async fn telemetry_preference_edge_cases() {
        let dir = tempfile::tempdir().unwrap();
        let (_server, index_url) = empty_gateways_index_server();

        // 1. Malformed pending files are ignored cleanly without crashing.
        let pending = dir.path().join(TELEMETRY_PREFERENCE_FILE);
        for bad in [
            "not = [valid toml",
            "telemetry-enabled = \"yes\"\n",
            "telemetry-prompted = true\n",
        ] {
            std::fs::write(&pending, bad).unwrap();
            assert_eq!(read_pending_telemetry_preference(dir.path()), None);
        }

        // 2. Local mode neither applies nor deletes the pending preference file.
        persist_telemetry_preference(dir.path(), true, true).unwrap();
        assert!(is_telemetry_prompted(dir.path()));
        let local_cfg = ws_api_test_args(OperationMode::Local, dir.path())
            .build()
            .await
            .unwrap();
        assert!(
            !local_cfg.telemetry.enabled,
            "local mode must ignore pending file"
        );
        assert!(
            pending.exists(),
            "local mode must leave pending file intact"
        );

        // 3. Pending enabled=false + CLI --telemetry-enabled: CLI wins this run, false saved.
        persist_telemetry_preference(dir.path(), false, true).unwrap();
        let mut cli = ws_api_test_args(OperationMode::Network, dir.path());
        cli.telemetry.enabled = Some(true);
        let booted = rebuild(cli, &index_url).await;
        assert!(booted.telemetry.enabled, "CLI wins for this run");
        assert!(
            !booted.telemetry.saved_enabled,
            "saved_enabled reflects persisted opt-out"
        );
        assert!(booted.telemetry.overridden_by_cli_or_env);
        assert_eq!(
            written_table(&booted).get("telemetry-enabled"),
            Some(&toml::Value::Boolean(false)),
            "one-off CLI flag must not overwrite pending opt-out"
        );

        // 4. Unparseable config.toml returns InvalidData.
        std::fs::write(dir.path().join("config.toml"), "not = [valid").unwrap();
        let err = persist_telemetry_preference(dir.path(), true, true).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    /// Concurrent live config writers (bandwidth cap + telemetry preference) share
    /// `LIVE_CONFIG_WRITE_LOCK` so neither can clobber the other's key.
    #[test]
    fn concurrent_bandwidth_and_telemetry_writes_preserve_both_keys() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.toml");
        std::fs::write(&cfg_path, "config-format = 3\n").unwrap();

        let dir_a = dir.path().to_path_buf();
        let path_b = cfg_path.clone();
        let t1 = std::thread::spawn(move || {
            for i in 0..25 {
                persist_telemetry_preference(&dir_a, i % 2 == 0, true).unwrap();
            }
        });
        let t2 = std::thread::spawn(move || {
            for i in 1..=25u64 {
                persist_total_bandwidth_limit(&path_b, Some(i * 1024 * 1024)).unwrap();
            }
        });
        t1.join().unwrap();
        t2.join().unwrap();

        let table: toml::Table =
            toml::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
        assert_eq!(
            table.get("telemetry-enabled"),
            Some(&toml::Value::Boolean(true))
        );
        assert_eq!(
            table.get("telemetry-prompted"),
            Some(&toml::Value::Boolean(true))
        );
        assert_eq!(
            table.get("total_bandwidth_limit"),
            Some(&toml::Value::Integer(25 * 1024 * 1024))
        );
    }
}
