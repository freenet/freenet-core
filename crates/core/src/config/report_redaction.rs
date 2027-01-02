//! Redaction of `config.toml` for `freenet service report` (#6516).
//!
//! Lives in the library, next to the config structs it classifies, so the
//! config tests can check the classification against every key the node
//! actually writes (`config::tests::report_redaction_classifies_every_emitted_key`).

/// Replaces the value of every config key not known to be safe.
pub const REDACTED: &str = "<redacted>";

/// What a report carries in place of a config file that cannot be redacted
/// key by key (not TOML, or not re-serializable).
pub const CONFIG_OMITTED: &str =
    "# config.toml could not be parsed as TOML, so it was left out of this report";

/// Config keys whose values are uploaded as-is, spelled kebab-case
/// ([`normalize_config_key`] maps the underscore spellings onto these).
///
/// An ALLOWLIST, not a denylist: a key missing from here is redacted. A new
/// config field therefore stays out of reports until someone decides it is
/// safe, rather than leaking until someone notices it is not. The cost of a
/// missed safe key is a less useful report; the cost of a missed secret is a
/// credential on a server. Every entry is a number, a flag, or a mode or
/// algorithm name chosen from a fixed set (`mode`, `log-level`,
/// `congestion-control`, `wasm-backend`, `compile-isolation`,
/// `otel-auth-mode`) or a short tuning string (`transport-quic`,
/// `quic-max-paths`, `quic-data-percent`); none is an address, an externally reachable port, a path, a host name, a
/// URL or a key. Everything else the node writes is in
/// [`LOCAL_ONLY_ADDRESS_KEYS`] or [`KNOWN_REDACTED_CONFIG_KEYS`].
pub const SAFE_CONFIG_KEYS: &[&str] = &[
    "mode",
    "log-level",
    "is-gateway",
    "max-blocking-threads",
    "max-hosting-storage",
    "hosting-disk-pct",
    "max-hosting-disk",
    "hosting-mem-share",
    "per-user-secret-quota",
    "local-delegate-secret-quota",
    "per-user-inactive-ttl",
    "inactive-user-sweep-interval",
    "module-cache-budget-bytes",
    "wasm-backend",
    "compile-isolation",
    "config-format",
    "enable-event-log",
    "shutdown-drain-secs",
    "bandwidth-limit",
    "total-bandwidth-limit",
    "min-bandwidth-per-connection",
    "event-loop-channel-capacity",
    "transient-budget",
    "transient-ttl-secs",
    "min-number-of-connections",
    "max-number-of-connections",
    "streaming-threshold",
    "ledbat-min-ssthresh",
    "congestion-control",
    "bbr-startup-rate",
    "transport-quic",
    "quic-max-paths",
    "quic-data-percent",
    "quic-floor-gate-percent",
    "quic-ignore-crash-breaker",
    "skip-load-from-network",
    "ws-api-port",
    "token-ttl-seconds",
    "token-cleanup-interval-seconds",
    "hosted-mode",
    "per-user-op-rate-limit",
    "per-user-op-burst",
    "per-user-export-min-interval-secs",
    "hosted-max-active-users",
    "telemetry-enabled",
    "telemetry-prompted",
    "transport-snapshot-interval-secs",
    "reference-ping-enabled",
    "iface-tx-enabled",
    "otel-telemetry-enabled",
    "otel-auth-mode",
];

/// Bind addresses kept only when they say nothing about the machine: a
/// loopback or unspecified (`0.0.0.0`, `::`) address is kept, since which of
/// those a node binds explains many "cannot connect" reports; any other
/// address is redacted.
pub const LOCAL_ONLY_ADDRESS_KEYS: &[&str] = &["network-address", "ws-api-address"];

/// Keys the node writes whose values are redacted, with the reason. Not used
/// by [`redact_config`] (anything not allowlisted is redacted anyway); it
/// exists so a test can require every key the node writes to be classified
/// on purpose, here or in [`SAFE_CONFIG_KEYS`].
pub const KNOWN_REDACTED_CONFIG_KEYS: &[(&str, &str)] = &[
    (
        "network-port",
        "with the uploader's IP it identifies the peer",
    ),
    ("public-network-address", "the node's public IP"),
    ("public-port", "with the public IP it identifies the peer"),
    ("location", "the peer's stable ring position"),
    ("blocked-addresses", "IP addresses"),
    ("allowed-host", "host names"),
    ("allowed-source-cidrs", "network ranges"),
    ("custom-domain-targets", "domains"),
    ("identity-handoff-source", "URLs"),
    ("identity-handoff-origins", "URLs"),
    ("transport-keypair", "path to the node's private key"),
    ("nonce", "path to secret material"),
    ("cipher", "path to secret material"),
    (
        "contracts-dir",
        "path; home directories carry the user name",
    ),
    ("delegates-dir", "path"),
    ("secrets-dir", "path"),
    ("db-dir", "path"),
    ("event-log", "path"),
    ("data-dir", "path"),
    ("config-dir", "path"),
    ("log-dir", "path"),
    ("wasmtime-cache-dir", "path"),
    ("inactive-user-sweep-permission-file", "path"),
    ("telemetry-endpoint", "a URL, which can carry credentials"),
    ("otel-endpoint", "a URL, which can carry credentials"),
];

/// The kebab-case spelling the lists above use: case-folded, `_` -> `-`.
pub fn normalize_config_key(key: &str) -> String {
    key.trim().to_ascii_lowercase().replace('_', "-")
}

/// The config as it goes into a report. Every table key is kept, at every
/// level, so the report shows what the operator set. A top-level scalar
/// value is kept only if its key is in [`SAFE_CONFIG_KEYS`] (or in
/// [`LOCAL_ONLY_ADDRESS_KEYS`] with a loopback or unspecified address);
/// everything else, including every value inside a nested table (a key name
/// there says nothing about what the table is), becomes [`REDACTED`].
/// Comments are dropped by the round trip. A file that does not parse as
/// TOML is replaced by [`CONFIG_OMITTED`], because there is then no way to
/// tell its values apart.
pub fn redact_config(raw: &str) -> String {
    let mut table: toml::Table = match raw.parse() {
        Ok(table) => table,
        Err(_) => return CONFIG_OMITTED.to_string(),
    };
    for (key, value) in table.iter_mut() {
        let key = normalize_config_key(key);
        // Allowlisted keys hold scalars; a table or array under one is not
        // what the allowlist reviewed, so it is redacted.
        let scalar = !value.is_table() && !value.is_array();
        let keep = (scalar && SAFE_CONFIG_KEYS.contains(&key.as_str()))
            || (LOCAL_ONLY_ADDRESS_KEYS.contains(&key.as_str())
                && value
                    .as_str()
                    .and_then(|v| v.parse::<std::net::IpAddr>().ok())
                    .is_some_and(|ip| ip.is_loopback() || ip.is_unspecified()));
        if !keep {
            redact_value(value);
        }
    }
    toml::to_string(&table).unwrap_or_else(|_| CONFIG_OMITTED.to_string())
}

/// Replaces a value with [`REDACTED`], keeping the keys of a table.
fn redact_value(value: &mut toml::Value) {
    if let toml::Value::Table(table) = value {
        table.iter_mut().for_each(|(_, v)| redact_value(v));
    } else {
        *value = toml::Value::String(REDACTED.to_string());
    }
}
