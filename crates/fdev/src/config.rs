use std::{
    fmt::Display,
    net::{IpAddr, Ipv4Addr},
    path::PathBuf,
};

use crate::{commands::PutType, wasm_runtime::ExecutorConfig};
use clap::ValueEnum;
use freenet::{config::ConfigPathsArgs, dev_tool::OperationMode};
use semver::Version;

#[derive(clap::Parser, Clone)]
#[clap(name = "Freenet Development Tool")]
#[clap(author = "The Freenet Project Inc.")]
#[clap(version = env!("CARGO_PKG_VERSION"))]
pub struct Config {
    #[clap(subcommand)]
    pub sub_command: SubCommand,
    #[clap(flatten)]
    pub additional: BaseConfig,
}

#[derive(clap::Parser, Clone)]
pub struct BaseConfig {
    #[clap(flatten)]
    pub(crate) paths: ConfigPathsArgs,
    /// Node operation mode.
    #[arg(value_enum, default_value_t=OperationMode::Local, env = "MODE")]
    pub mode: OperationMode,
    /// The port of the running local freenet node websocket API.
    #[arg(short, long, default_value = "7509", env = "WS_API_PORT")]
    pub(crate) port: u16,
    /// The ip address of freenet node to publish the contract to. If the node is running in local mode,
    /// The default value is `127.0.0.1`.
    #[arg(short, long, default_value_t = IpAddr::V4(Ipv4Addr::LOCALHOST))]
    pub(crate) address: IpAddr,
    /// Full WebSocket URL to connect to (e.g. ws://host:port/secret/v1/contract/command?encodingProtocol=native).
    /// When provided, --address and --port must not be specified.
    #[arg(long, env = "FREENET_NODE_URL", conflicts_with_all = ["address", "port"])]
    pub(crate) node_url: Option<String>,
}

#[derive(clap::Subcommand, Clone)]
pub enum SubCommand {
    Init(InitPackageConfig),
    New(NewPackageConfig),
    Build(BuildToolConfig),
    Inspect(crate::inspect::InspectConfig),
    Publish(PutConfig),
    /// Query the local node for information. Currently only shows open connections.
    Query {},
    /// Get detailed node diagnostics including network state, subscriptions, and metrics.
    Diagnostics {
        /// Contract keys to include in diagnostics (Base58 encoded)
        #[arg(long = "contract")]
        contract_keys: Vec<String>,
    },
    WasmRuntime(ExecutorConfig),
    Execute(RunCliConfig),
    Test(crate::testing::TestConfig),
    NetworkMetricsServer(crate::network_metrics_server::ServerConfig),
    /// Get the contract ID without publishing
    GetContractId(crate::commands::GetContractIdConfig),
    /// Verify network state consistency from telemetry event logs.
    ///
    /// Reads event log (AOF) files from one or more nodes, linearizes the
    /// state transitions, and detects anomalies that indicate consistency
    /// failures (missing broadcasts, unapplied updates, state divergence).
    VerifyState(crate::verify_state::VerifyStateConfig),
    /// Publish and manage static websites on Freenet.
    ///
    /// Use `init` to generate a signing keypair, `publish` to deploy a website,
    /// and `update` to push new content to an existing website.
    Website {
        #[clap(subcommand)]
        command: crate::website::WebsiteCommand,
    },
    /// Check that a contract's merge obeys the laws the network requires: that
    /// merging is order-independent, that merges grouped differently converge in one
    /// exchange and then settle on a state that re-merging the groupings and their
    /// inputs no longer changes, and that applying the same change twice does nothing
    /// the second time.
    ///
    /// A contract that breaks these usually cannot converge — two peers given the same
    /// updates in different orders end up with different state, never agree, and
    /// retry indefinitely. That is what this looks for.
    ///
    /// Runs the *same* verifier the network runs, so a finding here means exactly
    /// what it would mean on the network.
    ///
    /// Previously named `conformance`; that spelling still works.
    #[clap(alias = "conformance")]
    VerifyMerge(crate::conformance::ConformanceConfig),
}

impl SubCommand {
    pub fn is_child(&self) -> bool {
        if let SubCommand::Test(config) = self {
            if let crate::testing::TestMode::Network(config) = &config.command {
                return matches!(config.mode, crate::testing::network::Process::Peer);
            }
        }
        false
    }
}

/// Core CLI tool for interacting with the Freenet local node.
///
/// This tool allows the execution of commands against the local node
/// and is intended to be used for development and automated workflows.
#[derive(clap::Parser, Clone)]
pub struct RunCliConfig {
    /// Command to execute.
    #[clap(subcommand)]
    pub command: NodeCommand,
}

#[derive(clap::Subcommand, Clone)]
pub enum NodeCommand {
    Put(PutConfig),
    /// Get the current state of a contract.
    Get(GetConfig),
    Update(UpdateConfig),
    /// Subscribe to a contract and stream update notifications.
    Subscribe(SubscribeConfig),
    GetContractId(crate::commands::GetContractIdConfig),
}

/// Retrieves the current state of a contract from the network.
#[derive(clap::Parser, Clone)]
pub struct GetConfig {
    /// Contract key in Base58 format.
    pub(crate) key: String,
    /// Also return the contract code in the response.
    #[arg(long)]
    pub(crate) return_code: bool,
    /// Write the state to a file instead of stdout.
    #[arg(short, long)]
    pub(crate) output: Option<PathBuf>,
    /// Maximum seconds to wait for the node's response before giving up.
    /// Takes precedence over the `FDEV_RESPONSE_TIMEOUT` env var; when neither
    /// is set the default of 300s applies. See issue #4102.
    #[arg(long)]
    pub(crate) timeout: Option<u64>,
}

/// Subscribes to a contract and streams update notifications until interrupted.
#[derive(clap::Parser, Clone)]
pub struct SubscribeConfig {
    /// Contract key in Base58 format.
    pub(crate) key: String,
    /// Write each update to a file (overwritten on each update) instead of stdout.
    #[arg(short, long)]
    pub(crate) output: Option<PathBuf>,
    /// Maximum seconds to wait for the node's initial subscribe confirmation
    /// before giving up. Takes precedence over the `FDEV_RESPONSE_TIMEOUT` env
    /// var; when neither is set the default of 300s applies. See issue #4102.
    #[arg(long)]
    pub(crate) timeout: Option<u64>,
}

/// Updates a contract in the network.
#[derive(clap::Parser, Clone)]
pub struct UpdateConfig {
    /// Contract id of the contract being updated in Base58 format.
    pub(crate) key: String,
    /// The ip address of freenet node to update the contract to. If the node is running in local mode,
    /// The default value is `127.0.0.1`
    #[arg(short, long, default_value_t = IpAddr::V4(Ipv4Addr::LOCALHOST))]
    pub(crate) address: IpAddr,
    /// Path to the file being pushed to the contract. Interpreted as a
    /// `UpdateData::Delta` by default, or as a full-state replacement
    /// (`UpdateData::State`) when `--as-state` is set.
    pub(crate) delta: PathBuf,
    /// Send the file contents as a full state replacement (`UpdateData::State`)
    /// instead of the default delta (`UpdateData::Delta`). Use this when the
    /// contract's `update_state` only accepts full-state replacements.
    #[arg(long)]
    pub(crate) as_state: bool,
    /// Maximum seconds to wait for the node's response before giving up.
    /// Takes precedence over the `FDEV_RESPONSE_TIMEOUT` env var; when neither
    /// is set the default of 300s applies. See issue #4102.
    #[arg(long)]
    pub(crate) timeout: Option<u64>,
}

/// Publishes a new contract or delegate to the network.
// todo: make some of this options exclusive depending on the value of `package_type`
#[derive(clap::Parser, Clone)]
pub struct PutConfig {
    /// A path to the compiled WASM code file. For a contract this can be a packaged file built
    /// with `fdev build` or a raw `.wasm` file (detected by its WASM header). Delegates must be
    /// packaged with `fdev build`.
    #[arg(long)]
    pub(crate) code: PathBuf,

    /// A path to the file parameters for the contract/delegate. If not specified, will be published
    /// with empty parameters.
    #[arg(long)]
    pub(crate) parameters: Option<PathBuf>,
    /// Type of put to perform.
    #[clap(subcommand)]
    pub(crate) package_type: PutType,

    /// Flag that indicates if the node should subscribe to the contract.
    #[arg(long)]
    pub(crate) subscribe: bool,

    /// Maximum seconds to wait for the node's response before giving up.
    /// Takes precedence over the `FDEV_RESPONSE_TIMEOUT` env var; when neither
    /// is set the default of 300s applies. See issue #4102.
    #[arg(long)]
    pub(crate) timeout: Option<u64>,
}

/// Builds and packages a contract or delegate.
///
/// This tool compiles the WASM contract or delegate and writes the packaged result to
/// `build/freenet/` in the current project. It does not publish anything to the
/// network; use `fdev publish` for that.
#[derive(clap::Parser, Clone, Debug)]
pub struct BuildToolConfig {
    /// Compile the contract or delegate with specific features.
    #[arg(long)]
    pub(crate) features: Option<String>,

    /// Compile the contract or delegate with a specific API version.
    #[arg(long, value_parser = parse_version, default_value_t=Version::new(0, 0, 1))]
    pub(crate) version: Version,

    /// Output object type.
    #[arg(long, value_enum, default_value_t=PackageType::default())]
    pub(crate) package_type: PackageType,

    /// Compile in debug mode instead of release. Warning: Debug mode produces WASM files that are
    /// typically 40-50x larger than release mode (e.g., 10MB vs 200KB), which may exceed WebSocket
    /// message size limits and cause deployment failures. Use only for development and debugging.
    #[arg(long)]
    pub(crate) debug: bool,
}

#[derive(Default, Debug, Clone, Copy, ValueEnum)]
pub(crate) enum PackageType {
    #[default]
    Contract,
    Delegate,
}

impl PackageType {
    pub fn feature(&self) -> &'static str {
        match self {
            PackageType::Contract => "freenet-main-contract",
            PackageType::Delegate => "freenet-main-delegate",
        }
    }
}

impl Display for PackageType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PackageType::Contract => write!(f, "contract"),
            PackageType::Delegate => write!(f, "delegate"),
        }
    }
}

impl Default for BuildToolConfig {
    fn default() -> Self {
        Self {
            features: None,
            version: Version::new(0, 0, 1),
            package_type: PackageType::default(),
            debug: false,
        }
    }
}

fn parse_version(src: &str) -> Result<Version, String> {
    Version::parse(src).map_err(|e| e.to_string())
}

/// Initialize a new Freenet contract and/or app in the CWD by default.
#[derive(clap::Parser, Clone)]
pub struct InitPackageConfig {
    #[arg(id = "type", value_enum)]
    pub(crate) kind: ContractKind,
    #[arg(short, long, value_name = "PATH", value_hint = clap::ValueHint::DirPath)]
    pub(crate) path: Option<PathBuf>,
}

impl From<NewPackageConfig> for InitPackageConfig {
    fn from(NewPackageConfig { kind, path }: NewPackageConfig) -> Self {
        Self {
            kind,
            path: path.into(),
        }
    }
}

/// Create a new Freenet contract and/or app.
#[derive(clap::Parser, Clone)]
pub struct NewPackageConfig {
    #[arg(id = "type", value_enum)]
    pub(crate) kind: ContractKind,
    #[arg(value_name = "PATH", value_hint = clap::ValueHint::DirPath)]
    pub(crate) path: PathBuf,
}

#[derive(clap::ValueEnum, Clone)]
pub(crate) enum ContractKind {
    /// A web app container contract.
    WebApp,
    /// An standard contract.
    Contract,
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;

    use super::Config;

    /// Regression test for #5362: `fdev wasm-runtime` panicked inside clap on
    /// every invocation, including `--help`.
    ///
    /// `ExecutorConfig`'s `ArgGroup` listed its members by their kebab-cased
    /// *long flag* spellings (`"output-file"`, `"terminal-output"`) instead of
    /// the arg ids clap derives from the field names (`output_file`,
    /// `terminal_output`). Clap resolves a name in a group that matches no arg
    /// as a nested group, finds no such group, and hits
    /// `.expect(INTERNAL_ERROR_MSG)` in `Command::unroll_args_in_group`.
    ///
    /// `debug_assert` walks the whole command tree, so this guards every fdev
    /// subcommand rather than just `wasm-runtime`: a malformed clap definition
    /// anywhere in the CLI fails here instead of at a user's terminal.
    ///
    /// Note what this test depends on: the checks inside `debug_assert` are
    /// `#[cfg(debug_assertions)]`-gated, but `debug_assert` itself is not, so
    /// with assertions off it becomes a silently-passing no-op rather than a
    /// build error. It is live today because CI runs `cargo nextest` in the test
    /// profile and the workspace sets no `[profile.test] debug-assertions`
    /// override. If that ever changes, this test stops checking anything and
    /// `wasm_runtime_help_does_not_panic` below becomes the only guard.
    #[test]
    fn cli_definition_is_internally_consistent() {
        use clap::CommandFactory as _;
        Config::command().debug_assert();
    }

    /// `Config` deliberately has no `Debug`, so `Result::expect_err` is not
    /// available on a parse result. Recover the error by hand instead.
    fn expect_rejected(args: &[&str]) -> clap::Error {
        match Config::try_parse_from(args) {
            Ok(_) => panic!("expected `{}` to be rejected", args.join(" ")),
            Err(err) => err,
        }
    }

    /// Companion to `cli_definition_is_internally_consistent`. Clap's
    /// `debug_assert` checks compile out when `debug_assertions` are off, so on
    /// its own it would stop guarding a release build — and #5362 panicked in
    /// `unroll_args_in_group`, which is a plain `expect` that runs in every
    /// profile. Building the usage string for the required `ArgGroup` is what
    /// reached it, so render `wasm-runtime --help` for real.
    #[test]
    fn wasm_runtime_help_does_not_panic() {
        // clap reports --help as an error rather than a parsed config. Reaching
        // this line at all is the load-bearing half: the group walk happens
        // inside `try_parse_from`, so a regression panics before we get here.
        let err = expect_rejected(&["fdev", "wasm-runtime", "--help"]);
        assert_eq!(err.kind(), clap::error::ErrorKind::DisplayHelp);

        // `render()` does NOT re-walk the group — for `DisplayHelp` the text is
        // already built during parse and stored as `Message::Formatted`, which
        // `render()` hands back verbatim. So assert something the flag list
        // alone cannot satisfy: that the usage line still presents the two sinks
        // as one required either/or group. A bare `--terminal-output` substring
        // would match the per-flag "Options:" listing even with the group gone.
        let rendered = err.render().to_string();
        assert!(
            rendered.contains("<--output-file <OUTPUT_FILE>|--terminal-output>"),
            "usage line should show the output group; got:\n{rendered}"
        );
    }

    /// While the group's members were misspelled the constraint it exists to
    /// enforce was dead as well as fatal, so pin the behaviour rather than only
    /// the absence of the panic: exactly one output sink, never zero or two.
    #[test]
    fn wasm_runtime_requires_exactly_one_output_sink() {
        // Neither sink: the required group rejects it.
        let err = expect_rejected(&["fdev", "wasm-runtime", "--input-file", "/tmp/in"]);
        assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);

        // Both sinks: the group is mutually exclusive.
        let err = expect_rejected(&[
            "fdev",
            "wasm-runtime",
            "--input-file",
            "/tmp/in",
            "--output-file",
            "/tmp/out",
            "--terminal-output",
            "--deserialization-format",
            "json",
        ]);
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);

        // Exactly one sink: accepted. `--deserialization-format` is passed so
        // this case stays valid whichever way #5416 is resolved — today only
        // `terminal_output` carries `requires = "fmt"`, and this test should
        // not quietly pin that asymmetry while testing the output group.
        assert!(
            Config::try_parse_from([
                "fdev",
                "wasm-runtime",
                "--input-file",
                "/tmp/in",
                "--output-file",
                "/tmp/out",
                "--deserialization-format",
                "json",
            ])
            .is_ok(),
            "one output sink should satisfy the output group"
        );
    }

    /// Regression test for #4088: `fdev publish --release` used to bail
    /// unconditionally with "Cannot publish contracts in the network yet".
    /// After the fix the `--release` flag no longer exists on `publish`;
    /// passing it should be a CLI parse error, not a silent rejection at
    /// runtime.
    #[test]
    fn publish_does_not_accept_release_flag() {
        let result = Config::try_parse_from([
            "fdev",
            "publish",
            "--code",
            "contract.wasm",
            "--release", // must not exist
            "contract",
        ]);
        let err_msg = result
            .as_ref()
            .map(|_| String::new())
            .unwrap_or_else(|e| e.to_string());
        assert!(
            result.is_err(),
            "fdev publish --release should be a parse error after #4088 removal, but parsed OK"
        );
        assert!(
            err_msg.contains("--release") || err_msg.contains("release"),
            "error message should mention the unknown flag, got: {err_msg}"
        );
    }

    /// Regression test for #4088: `fdev execute update <KEY> <DELTA> <RELEASE>`
    /// used to accept a positional `release: bool` argument that bailed
    /// unconditionally when true. After the fix the positional arg is gone.
    #[test]
    fn execute_update_does_not_accept_positional_release_bool() {
        // Passing "true" as a third positional arg should now be rejected
        // because UpdateConfig only accepts key + delta.
        let result = Config::try_parse_from([
            "fdev",
            "execute",
            "update",
            "SomeBase58ContractKey",
            "/tmp/delta.bin",
            "true", // was the `release: bool` positional; must not exist
        ]);
        assert!(
            result.is_err(),
            "fdev execute update with a third positional arg should fail after #4088 removal"
        );
    }

    // -----------------------------------------------------------------
    // #4102: `--timeout <seconds>` on publish / execute {put,get,update}.
    // These parse assertions fail to COMPILE on pre-fix code because the
    // `timeout` field does not exist on the config structs yet.
    // -----------------------------------------------------------------

    use super::{NodeCommand, SubCommand};
    use crate::commands::PutType;

    #[test]
    fn publish_accepts_timeout_flag() {
        let config = Config::try_parse_from([
            "fdev",
            "publish",
            "--code",
            "contract.wasm",
            "--timeout",
            "600",
            "contract",
        ])
        .expect("publish --timeout 600 should parse");
        match config.sub_command {
            SubCommand::Publish(put) => {
                assert_eq!(put.timeout, Some(600));
                assert!(matches!(put.package_type, PutType::Contract(_)));
            }
            _ => panic!("expected Publish subcommand"),
        }
    }

    #[test]
    fn publish_timeout_defaults_to_none_when_omitted() {
        let config =
            Config::try_parse_from(["fdev", "publish", "--code", "contract.wasm", "contract"])
                .expect("publish without --timeout should parse");
        match config.sub_command {
            SubCommand::Publish(put) => assert_eq!(put.timeout, None),
            _ => panic!("expected Publish subcommand"),
        }
    }

    #[test]
    fn execute_put_accepts_timeout_flag() {
        let config = Config::try_parse_from([
            "fdev",
            "execute",
            "put",
            "--code",
            "contract.wasm",
            "--timeout",
            "45",
            "contract",
        ])
        .expect("execute put --timeout 45 should parse");
        match config.sub_command {
            SubCommand::Execute(run) => match run.command {
                NodeCommand::Put(put) => assert_eq!(put.timeout, Some(45)),
                _ => panic!("expected Put command"),
            },
            _ => panic!("expected Execute subcommand"),
        }
    }

    #[test]
    fn execute_get_accepts_timeout_flag() {
        let config = Config::try_parse_from([
            "fdev",
            "execute",
            "get",
            "SomeBase58ContractKey",
            "--timeout",
            "42",
        ])
        .expect("execute get --timeout 42 should parse");
        match config.sub_command {
            SubCommand::Execute(run) => match run.command {
                NodeCommand::Get(get) => assert_eq!(get.timeout, Some(42)),
                _ => panic!("expected Get command"),
            },
            _ => panic!("expected Execute subcommand"),
        }
    }

    #[test]
    fn execute_update_accepts_timeout_flag() {
        let config = Config::try_parse_from([
            "fdev",
            "execute",
            "update",
            "SomeBase58ContractKey",
            "/tmp/delta.bin",
            "--timeout",
            "42",
        ])
        .expect("execute update --timeout 42 should parse");
        match config.sub_command {
            SubCommand::Execute(run) => match run.command {
                NodeCommand::Update(update) => assert_eq!(update.timeout, Some(42)),
                _ => panic!("expected Update command"),
            },
            _ => panic!("expected Execute subcommand"),
        }
    }

    #[test]
    fn execute_subscribe_accepts_timeout_flag() {
        let config = Config::try_parse_from([
            "fdev",
            "execute",
            "subscribe",
            "SomeBase58ContractKey",
            "--timeout",
            "42",
        ])
        .expect("execute subscribe --timeout 42 should parse");
        match config.sub_command {
            SubCommand::Execute(run) => match run.command {
                NodeCommand::Subscribe(subscribe) => assert_eq!(subscribe.timeout, Some(42)),
                _ => panic!("expected Subscribe command"),
            },
            _ => panic!("expected Execute subcommand"),
        }
    }

    #[test]
    fn website_publish_accepts_timeout_flag() {
        use crate::website::WebsiteCommand;
        let config = Config::try_parse_from([
            "fdev",
            "website",
            "publish",
            "/tmp/site",
            "--key",
            "my-site",
            "--timeout",
            "120",
        ])
        .expect("website publish --timeout 120 should parse");
        match config.sub_command {
            SubCommand::Website { command } => match command {
                WebsiteCommand::Publish { timeout, .. } => assert_eq!(timeout.timeout, Some(120)),
                _ => panic!("expected Publish website command"),
            },
            _ => panic!("expected Website subcommand"),
        }
    }

    #[test]
    fn website_update_accepts_timeout_flag() {
        use crate::website::WebsiteCommand;
        let config = Config::try_parse_from([
            "fdev",
            "website",
            "update",
            "/tmp/site",
            "--key",
            "my-site",
            "--timeout",
            "120",
        ])
        .expect("website update --timeout 120 should parse");
        match config.sub_command {
            SubCommand::Website { command } => match command {
                // `update` is another name for `publish`.
                WebsiteCommand::Publish { timeout, .. } => assert_eq!(timeout.timeout, Some(120)),
                _ => panic!("expected Update website command"),
            },
            _ => panic!("expected Website subcommand"),
        }
    }
}
