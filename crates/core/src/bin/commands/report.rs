//! Diagnostic report generation and upload for debugging.
//!
//! Collects system info, logs, config, and optional problem description,
//! then uploads to the Freenet report server for debugging.

use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use clap::Args;
use flate2::Compression;
use flate2::write::GzEncoder;
use freenet::config::ConfigPaths;
use freenet::config::report_redaction::{CONFIG_OMITTED, REDACTED, redact_config};
use freenet::tracing::tracer::get_log_dir;
use freenet::util::os_trust::{OsTrustSummary, add_os_root_certificates};
use freenet_stdlib::client_api::{
    ClientRequest, HostResponse, NodeDiagnosticsConfig, NodeDiagnosticsResponse, NodeQuery,
    QueryResponse, WebApi,
};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{self, BufRead, BufReader, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration as StdDuration;
use tokio_tungstenite::connect_async;

/// Older releases upload to `https://nova.locut.us/api/reports`; the server
/// keeps that route for them.
const DEFAULT_REPORT_SERVER: &str = "https://telemetry.freenet.org/api/reports";
/// Only include log entries from the last 30 minutes
const LOG_RETENTION_MINUTES: i64 = 30;
/// Maximum size of each log stream in the report (2 MB for the main log and
/// 2 MB for the error log)
const MAX_TOTAL_LOG_SIZE: usize = 2 * 1024 * 1024;
/// How much of the service wrapper's log a report carries, from its end.
const MAX_WRAPPER_LOG_SIZE: usize = 64 * 1024;
/// Maximum length for a single log line (10 KB) - longer lines are truncated
const MAX_LINE_LENGTH: usize = 10 * 1024;
/// Default WebSocket API port
const DEFAULT_WS_API_PORT: u16 = 7509;
/// Timeout for a single WebSocket connect+query attempt. A struggling node
/// is exactly the case we most need diagnostics for, so err on the side of
/// waiting longer rather than dropping the field silently.
const WS_TIMEOUT_SECS: u64 = 15;
/// Number of additional retry attempts after the initial query times out.
/// Connection refused is not retried: that signals the node isn't running.
const WS_RETRY_ATTEMPTS: u32 = 1;
/// Loopback hosts to try, in order. Both are attempted so that
/// `ws-api-address = "::"` combined with `IPV6_V6ONLY=1` (or a v4-only
/// bind) doesn't silently drop the diagnostics.
const LOOPBACK_HOSTS: &[&str] = &["127.0.0.1", "[::1]"];
/// Appended to upload failures. Private, not the public Matrix room: the saved
/// report holds the node's redacted config and recent logs (peer addresses
/// included).
const SEND_LOCALLY_HINT: &str = "To send it another way, re-run with `--local <PATH>` \
     to save it to a file and send that file privately to a Freenet developer, \
     e.g. as a direct message on Matrix (it contains your redacted config and recent \
     logs, which include peer IP addresses)";

#[derive(Args, Debug, Clone)]
pub struct ReportCommand {
    /// Save report locally instead of uploading
    #[arg(long, value_name = "PATH")]
    pub local: Option<PathBuf>,

    /// Problem description (skips interactive prompt)
    #[arg(long, short = 'm')]
    pub message: Option<String>,

    /// Skip problem description prompt
    #[arg(long)]
    pub no_message: bool,

    /// Override upload server URL
    #[arg(long, default_value = DEFAULT_REPORT_SERVER)]
    pub server: String,

    /// Upload without asking for confirmation. Needed when there is no
    /// terminal (scripts, CI), where the report is otherwise not uploaded.
    /// Without a terminal the problem-description prompt is skipped too;
    /// pass `--message` to include one.
    #[arg(long, short = 'y')]
    pub yes: bool,
}

/// Whether the upload may proceed, and whether to ask first. Decided before
/// anything is collected, so a non-interactive run fails fast instead of
/// gathering a report it will not send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadGate {
    /// `--yes`: upload without asking.
    SkipPrompt,
    /// Interactive: show what will be sent and ask, defaulting to No.
    Ask,
    /// No `--yes` and no terminal to ask on: refuse rather than upload
    /// unconfirmed, and rather than wait forever on a prompt nobody sees.
    Refuse,
}

/// `interactive` is whether both stdin (the answer) and stderr (the summary
/// and the question) are terminals. Checking stdin alone would let
/// `report 2>file` wait on a question the user cannot see.
fn upload_gate(yes: bool, interactive: bool) -> UploadGate {
    if yes {
        UploadGate::SkipPrompt
    } else if interactive {
        UploadGate::Ask
    } else {
        UploadGate::Refuse
    }
}

const NON_INTERACTIVE_REFUSAL: &str = "Not uploading: stdin or stderr is not a terminal, so \
     there is no way to confirm what the report sends (hostname, recent logs, redacted config and live \
     node diagnostics). Re-run with `--yes` to upload without confirmation, or with \
     `--local <PATH>` to save the report to a file instead.";

/// Whether `run` refuses before collecting anything: only an upload needs
/// confirmation, so `--local` is never refused.
fn refused_before_collecting(local: bool, gate: UploadGate) -> bool {
    !local && gate == UploadGate::Refuse
}

/// What `run` does with the collected report.
#[derive(Debug, PartialEq, Eq)]
enum Delivery<'a> {
    SaveLocal(&'a Path),
    Upload,
    NotUploaded,
}

/// `--local` saves without asking; otherwise the upload goes ahead only if
/// [`upload_confirmed`] says so.
fn delivery<'a>(
    local: Option<&'a Path>,
    gate: UploadGate,
    reader: &mut impl BufRead,
    writer: &mut impl Write,
    server: &str,
) -> Result<Delivery<'a>> {
    if let Some(path) = local {
        return Ok(Delivery::SaveLocal(path));
    }
    Ok(if upload_confirmed(gate, reader, writer, server)? {
        Delivery::Upload
    } else {
        Delivery::NotUploaded
    })
}

/// What a declined upload prints: that nothing was sent, the description
/// back (it was typed for this report and is otherwise lost), and how to keep
/// a copy. On stderr in `run`, with the question it answers.
fn write_not_uploaded(writer: &mut impl Write, description: Option<&str>) -> Result<()> {
    writeln!(writer, "Report not uploaded.")?;
    if let Some(message) = description {
        writeln!(writer, "Your description, so it is not lost:")?;
        writeln!(writer, "{message}")?;
    }
    writeln!(
        writer,
        "To keep a copy instead, re-run with `--local <PATH>` to save it to a file."
    )?;
    Ok(())
}

/// Whether to upload, per `gate`: `--yes` uploads without reading anything,
/// an interactive run asks, and a run with no way to ask is refused.
fn upload_confirmed(
    gate: UploadGate,
    reader: &mut impl BufRead,
    writer: &mut impl Write,
    server: &str,
) -> Result<bool> {
    match gate {
        UploadGate::SkipPrompt => Ok(true),
        UploadGate::Ask => confirm_upload(reader, writer, server),
        UploadGate::Refuse => anyhow::bail!(NON_INTERACTIVE_REFUSAL),
    }
}

/// Shows the upload destination and asks for a y/N answer, default No. Only
/// `y` or `yes` (any case) uploads; anything else, including an empty line
/// or end of input, declines.
fn confirm_upload(
    reader: &mut impl BufRead,
    writer: &mut impl Write,
    server: &str,
) -> Result<bool> {
    writeln!(writer)?;
    write!(writer, "Upload this report to {server}? [y/N] ")?;
    writer.flush()?;
    let mut answer = String::new();
    reader
        .read_line(&mut answer)
        .context("Failed to read confirmation")?;
    let answer = answer.trim().to_ascii_lowercase();
    Ok(answer == "y" || answer == "yes")
}

#[derive(Serialize, Deserialize, Debug)]
pub struct DiagnosticReport {
    /// Client timestamp for clock skew detection
    pub client_timestamp: String,
    /// System information
    pub system_info: SystemInfo,
    /// Version and build info
    pub version_info: VersionInfo,
    /// Log file contents
    pub logs: LogContents,
    /// Config file contents (if available), redacted by [`redact_config`]
    /// in [`sanitize_report`]: every key is kept, values of keys not known to
    /// be safe are replaced.
    pub config: Option<String>,
    /// Network status (if node is running and responded successfully)
    pub network_status: Option<String>,
    /// Reason `network_status` is missing (connection refused, timeout, etc.).
    /// Populated whenever `network_status` is `None`, so the report never
    /// silently drops the field without telling us why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network_status_error: Option<String>,
    /// Why auto-update is holding off, when an update recently failed to
    /// download (#5799). Read from the state directory, so it is present even
    /// when the failure is older than the log window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_update_status: Option<String>,
    /// User's problem description
    pub user_message: Option<String>,
    /// Whether `sanitize_report` had this user's home directory to rewrite
    /// to `~`. Never sent: it only decides what the summary may promise.
    #[serde(skip)]
    pub home_rewritten: bool,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct SystemInfo {
    pub os: String,
    pub arch: String,
    pub hostname: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct VersionInfo {
    pub version: String,
    pub git_commit: String,
    pub git_dirty: bool,
    pub build_timestamp: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct LogContents {
    pub main_log: Option<String>,
    pub error_log: Option<String>,
    /// Size of the filtered log content included in the report
    pub main_log_size_bytes: u64,
    /// Size of the filtered error log content included in the report
    pub error_log_size_bytes: u64,
    /// Original size of the main log file on disk
    #[serde(default)]
    pub main_log_original_size_bytes: u64,
    /// Original size of the error log file on disk
    #[serde(default)]
    pub error_log_original_size_bytes: u64,
    /// The end of the service wrapper's log (Windows, and the macOS tray
    /// path), which holds `freenet update`'s output, so a failed auto-update
    /// shows why (#5799). Its lines carry no date, so it is cut by size
    /// rather than by the time window the node's logs use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wrapper_log: Option<String>,
    /// Why logs are missing or incomplete: the log directory or a log file
    /// (the wrapper log included) could not be read, or there was nothing
    /// there. Without it every one of those looks like a node that logged
    /// `0 bytes` (#5234).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs_error: Option<String>,
}

#[derive(Deserialize, Debug)]
struct UploadResponse {
    code: String,
}

impl ReportCommand {
    pub fn run(
        &self,
        version: &str,
        git_commit: &str,
        git_dirty: &str,
        build_timestamp: &str,
        config_dirs: Arc<ConfigPaths>,
    ) -> Result<()> {
        let interactive = io::stdin().is_terminal() && io::stderr().is_terminal();
        let gate = upload_gate(self.yes, interactive);
        if refused_before_collecting(self.local.is_some(), gate) {
            anyhow::bail!(NON_INTERACTIVE_REFUSAL);
        }

        println!("Collecting diagnostic info...");

        // Collect all diagnostic data
        let report = self.collect_report(
            version,
            git_commit,
            git_dirty,
            build_timestamp,
            &config_dirs,
        )?;

        // Print summary
        self.print_summary(&report);

        // The question goes to stderr, with the summary, so it is seen even
        // when stdout is redirected.
        match delivery(
            self.local.as_deref(),
            gate,
            &mut io::stdin().lock(),
            &mut io::stderr(),
            &self.server,
        )? {
            Delivery::SaveLocal(path) => self.save_local(&report, path)?,
            Delivery::Upload => {
                let rt = tokio::runtime::Runtime::new()?;
                rt.block_on(self.upload_report(&report))?;
            }
            Delivery::NotUploaded => {
                write_not_uploaded(&mut io::stderr(), report.user_message.as_deref())?
            }
        }

        Ok(())
    }

    fn collect_report(
        &self,
        version: &str,
        git_commit: &str,
        git_dirty: &str,
        build_timestamp: &str,
        config_dirs: &ConfigPaths,
    ) -> Result<DiagnosticReport> {
        let system_info = SystemInfo {
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            hostname: hostname::get()
                .map(|h| h.to_string_lossy().to_string())
                .unwrap_or_else(|_| "unknown".to_string()),
        };

        let version_info = VersionInfo {
            version: version.to_string(),
            git_commit: git_commit.to_string(),
            git_dirty: git_dirty == " (dirty)",
            build_timestamp: build_timestamp.to_string(),
        };

        let logs = self.collect_logs(config_dirs.log_dir().map(Path::to_path_buf))?;
        // The raw config is read here to find the WS API port; it is redacted
        // by `sanitize_report` below, before the report is returned.
        let raw_config = self.collect_config(&config_dirs.config_dir());
        let (network_status, network_status_error) = match self.collect_network_status(&raw_config)
        {
            Ok(diag) => (Some(diag), None),
            Err(e) => (None, Some(e)),
        };
        let auto_update_status = super::rollback::update_cooldown_summary(version);
        let user_message = self.get_user_message()?;

        let client_timestamp = chrono::Utc::now().to_rfc3339();

        let mut report = DiagnosticReport {
            client_timestamp,
            system_info,
            version_info,
            logs,
            config: raw_config,
            network_status,
            network_status_error,
            auto_update_status,
            user_message,
            home_rewritten: false,
        };
        sanitize_report(&mut report, &home_spellings(), &login_names());
        Ok(report)
    }

    fn collect_logs(&self, log_dir: Option<PathBuf>) -> Result<LogContents> {
        let log_dir = log_dir
            .or_else(get_log_dir)
            .context("Unsupported platform for log collection")?;

        let mut problems = LogProblems::default();

        // Find log files - support both legacy names and rolling log patterns
        let main_log_files = find_log_files(&log_dir, "freenet", &mut problems);
        let error_log_files = find_log_files(&log_dir, "freenet.error", &mut problems);

        let (main_log, main_log_original_size) =
            read_and_merge_log_files(&main_log_files, &mut problems);
        let (error_log, error_log_original_size) =
            read_and_merge_log_files(&error_log_files, &mut problems);

        // Nothing failed, yet there may be nothing to send: say which it is.
        if problems.0.is_empty() {
            if main_log_files.is_empty() && error_log_files.is_empty() {
                problems.push(format!("no log files found in {}", log_dir.display()));
            } else if main_log_original_size + error_log_original_size == 0 {
                problems.push(format!("log files are empty in {}", log_dir.display()));
            }
        }
        let wrapper_log = read_wrapper_log_tail(&log_dir, MAX_WRAPPER_LOG_SIZE, &mut problems);

        // Calculate filtered content sizes
        let main_log_size = main_log.as_ref().map(|s| s.len() as u64).unwrap_or(0);
        let error_log_size = error_log.as_ref().map(|s| s.len() as u64).unwrap_or(0);

        Ok(LogContents {
            main_log,
            error_log,
            main_log_size_bytes: main_log_size,
            error_log_size_bytes: error_log_size,
            main_log_original_size_bytes: main_log_original_size,
            error_log_original_size_bytes: error_log_original_size,
            wrapper_log,
            logs_error: problems.into_message(),
        })
    }

    fn collect_config(&self, config_dir: &Path) -> Option<String> {
        // The node's file in the given config dir: the service's shared
        // file, or `freenet local`'s own when there is no service (#6779).
        if let Some(content) = super::open_link::node_config_content(config_dir) {
            return Some(content);
        }
        // Try standard config locations
        let config_paths = [
            dirs::config_dir().map(|p| p.join("freenet").join("config.toml")),
            dirs::home_dir().map(|p| p.join(".config").join("freenet").join("config.toml")),
        ];

        for path in config_paths.into_iter().flatten() {
            if path.exists() {
                if let Ok(content) = fs::read_to_string(&path) {
                    return Some(content);
                }
            }
        }

        None
    }

    /// Query the local node for live diagnostics. Returns the serialized
    /// diagnostics on success, or a human-readable error string on failure
    /// so the report can record *why* the field is missing rather than
    /// silently dropping it.
    ///
    /// Worst-case duration is `LOOPBACK_HOSTS.len() * (WS_RETRY_ATTEMPTS + 1) * WS_TIMEOUT_SECS`
    /// seconds. Prints progress so the user isn't left staring at a blank
    /// terminal during a degraded-node query.
    fn collect_network_status(&self, config_content: &Option<String>) -> Result<String, String> {
        let ws_port = config_content
            .as_ref()
            .and_then(|c| parse_ws_port_from_config(c))
            .unwrap_or(DEFAULT_WS_API_PORT);

        let rt = tokio::runtime::Runtime::new()
            .map_err(|e| format!("failed to create tokio runtime: {e}"))?;

        let worst_case_secs =
            LOOPBACK_HOSTS.len() as u64 * (WS_RETRY_ATTEMPTS as u64 + 1) * WS_TIMEOUT_SECS;
        print!("  Querying local node diagnostics (up to {worst_case_secs}s)... ");
        io::stdout().flush().ok();

        let result = rt.block_on(query_with_fallback(
            ws_port,
            WS_RETRY_ATTEMPTS,
            StdDuration::from_secs(WS_TIMEOUT_SECS),
        ));
        match &result {
            Ok(_) => println!("ok"),
            Err(e) => println!("unreachable ({e})"),
        }
        result
    }

    fn get_user_message(&self) -> Result<Option<String>> {
        // Check for --message flag
        if let Some(ref msg) = self.message {
            return Ok(Some(msg.clone()));
        }

        // --no-message, or no terminal to type on (a `--yes` script, a
        // `--local` run from cron) or to show the prompt on (`2>log`):
        // reading stdin would hang on an unseen prompt or swallow input
        // never meant as a description.
        if !self.prompts_for_description(io::stdin().is_terminal(), io::stderr().is_terminal()) {
            return Ok(None);
        }

        // Interactive prompt, on stderr like the confirmation question, so
        // it is seen when stdout is redirected.
        eprintln!();
        eprintln!(
            "What issue are you experiencing? (Enter on empty line to finish, or just Enter to skip)"
        );
        eprint!("> ");
        io::stderr().flush()?;

        let stdin = io::stdin();
        let mut lines = Vec::new();

        for line in stdin.lock().lines() {
            let line = line.context("Failed to read input")?;

            if line.is_empty() {
                // Empty line = done
                break;
            }

            lines.push(line);
            eprint!("> ");
            io::stderr().flush()?;
        }

        if lines.is_empty() {
            Ok(None)
        } else {
            Ok(Some(lines.join("\n")))
        }
    }

    /// Whether to ask for a problem description: not when one was given or
    /// declined on the command line, and only when stdin and stderr (where
    /// the prompt is written) are both terminals.
    fn prompts_for_description(&self, stdin_is_terminal: bool, stderr_is_terminal: bool) -> bool {
        self.message.is_none() && !self.no_message && stdin_is_terminal && stderr_is_terminal
    }

    /// On stderr, beside the confirmation question, so both are seen even
    /// when stdout is redirected.
    fn print_summary(&self, report: &DiagnosticReport) {
        for line in summary_lines(report) {
            eprintln!("{line}");
        }
    }

    fn save_local(&self, report: &DiagnosticReport, path: &Path) -> Result<()> {
        let json = serde_json::to_string_pretty(report)?;
        // Owner-only on Unix: the file holds logs with peer addresses.
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options
            .open(path)
            .and_then(|mut file| {
                // `mode` applies only when the file is created; tighten an
                // existing file too.
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    file.set_permissions(fs::Permissions::from_mode(0o600))?;
                }
                file.write_all(json.as_bytes())
            })
            .context("Failed to write report to file")?;
        println!();
        println!("Report saved to: {}", path.display());
        println!("{}", LOCAL_FILE_PERMISSIONS);
        Ok(())
    }

    async fn upload_report(&self, report: &DiagnosticReport) -> Result<()> {
        self.upload_report_with(report, reqwest::Client::builder())
            .await
    }

    /// `base` is a fresh `reqwest::Client::builder()` in production; tests pass
    /// one that ignores proxy settings in the environment.
    async fn upload_report_with(
        &self,
        report: &DiagnosticReport,
        base: reqwest::ClientBuilder,
    ) -> Result<()> {
        println!();
        print!("Uploading report...");
        io::stdout().flush()?;

        // Serialize to JSON
        let json = serde_json::to_vec(report)?;

        // Gzip compress
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&json)?;
        let compressed = encoder.finish()?;

        // Upload
        // OS roots so this works behind TLS-intercepting proxies, whose CA
        // lives in the OS store (see util::os_trust for which clients opt in).
        let (builder, os_trust) = add_os_root_certificates(
            base.user_agent("freenet-report")
                .connect_timeout(StdDuration::from_secs(30))
                .timeout(StdDuration::from_secs(300)),
        );
        let client = builder
            .build()
            .with_context(|| format!("Failed to set up the upload. {SEND_LOCALLY_HINT}"))?;

        let mut response = client
            .post(&self.server)
            .header("Content-Type", "application/json")
            .header("Content-Encoding", "gzip")
            .body(compressed)
            .send()
            .await
            .map_err(|error| upload_send_error(error, &os_trust))?;

        // Capped whatever the status: a captive portal or proxy page can be
        // large, and this upload trusts OS-installed CAs in addition to bundled roots.
        let status = response.status();
        let (body, read_error) = read_capped(&mut response).await;
        if !status.is_success() {
            // Whatever arrived is worth showing, even if the read broke off.
            let shown = printable_error_body(&String::from_utf8_lossy(&body));
            anyhow::bail!("Upload failed: {status} - {shown}. {SEND_LOCALLY_HINT}");
        }
        if let Some(error) = read_error {
            return Err(anyhow::Error::new(error).context(format!(
                "Failed to read upload response. {SEND_LOCALLY_HINT}"
            )));
        }

        // A 200 that is not our JSON is usually a captive portal or proxy page.
        let upload_response: UploadResponse = serde_json::from_slice(&body)
            .with_context(|| format!("Failed to parse upload response. {SEND_LOCALLY_HINT}"))?;
        // The response may come through an interceptor this upload trusts, so
        // never print a code that could drive the terminal.
        let code = validated_report_code(&upload_response.code)
            .with_context(|| format!("Unexpected upload response. {SEND_LOCALLY_HINT}"))?;

        println!(" done");
        println!();
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        println!("  Report code: {code}");
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        println!();
        println!("Share this code with the Freenet team on Matrix.");

        Ok(())
    }
}

/// The summary `freenet service report` prints before uploading: every part
/// of the report, its size, and what in it can identify the user, so the
/// confirmation that follows is an informed one.
fn summary_lines(report: &DiagnosticReport) -> Vec<String> {
    let mut lines = vec!["The report contains:".to_string()];
    lines.push(format!(
        "  - Hostname: {} (sent as is; it may contain your name)",
        report.system_info.hostname
    ));
    lines.push(format!(
        "  - Version: {} ({}{})",
        report.version_info.version,
        report.version_info.git_commit,
        if report.version_info.git_dirty {
            " dirty"
        } else {
            ""
        }
    ));
    lines.push(format!(
        "  - OS: {} {}",
        report.system_info.os, report.system_info.arch
    ));

    let filtered_size = report.logs.main_log_size_bytes + report.logs.error_log_size_bytes;
    let original_size =
        report.logs.main_log_original_size_bytes + report.logs.error_log_original_size_bytes;
    let contents = log_contents(report.home_rewritten);
    // The note on what logs contain stays whenever any log is sent.
    let nothing_sent = filtered_size == 0 && report.logs.wrapper_log.is_none();
    let detail = match &report.logs.logs_error {
        Some(error) if nothing_sent => error.clone(),
        Some(error) => format!("{contents}; incomplete: {error}"),
        None => contents.to_string(),
    };
    if original_size > filtered_size {
        lines.push(format!(
            "  - Logs: {} (last {} min of {} on disk; {detail})",
            format_bytes(filtered_size),
            LOG_RETENTION_MINUTES,
            format_bytes(original_size),
        ));
    } else {
        lines.push(format!(
            "  - Logs: {} ({detail})",
            format_bytes(filtered_size)
        ));
    }
    if let Some(wrapper) = &report.logs.wrapper_log {
        lines.push(format!(
            "  - Service wrapper log: {}",
            format_bytes(wrapper.len() as u64)
        ));
    }

    match &report.config {
        Some(config) if config == CONFIG_OMITTED => {
            lines.push("  - Config: found, but not valid TOML, so it is left out".to_string())
        }
        Some(config) => lines.push(format!(
            "  - Config: {} ({} values redacted: addresses, ports, paths, keys, hosts and \
             any setting not known to be safe)",
            format_bytes(config.len() as u64),
            config.matches(REDACTED).count()
        )),
        None => lines.push("  - Config: not found".to_string()),
    }
    match (&report.network_status, &report.network_status_error) {
        (Some(diag), _) => lines.push(format!(
            "  - Node diagnostics: {} (node running; includes its peer id, ring location, \
             public listening address, connected peers' addresses, and the keys of the \
             contracts it is subscribed to, which can identify e.g. River rooms)",
            format_bytes(diag.len() as u64)
        )),
        (None, Some(err)) => lines.push(format!("  - Node status: unreachable ({err})")),
        (None, None) => lines.push("  - Node status: not running or unreachable".to_string()),
    }
    if let Some(message) = &report.user_message {
        lines.push(format!(
            "  - Your description: {}",
            format_bytes(message.len() as u64)
        ));
    }
    if let Some(status) = &report.auto_update_status {
        lines.push(format!("  - Auto-update: {status}"));
    }
    lines
}

/// What `--local` says about who can read the saved file.
#[cfg(unix)]
const LOCAL_FILE_PERMISSIONS: &str = "The file is readable only by you (mode 0600).";
#[cfg(not(unix))]
const LOCAL_FILE_PERMISSIONS: &str =
    "The file has your system's default permissions; keep it private, it holds your logs.";

/// What the logs line of the summary says they contain. Promises `~` only
/// when there was a home directory to rewrite.
fn log_contents(home_rewritten: bool) -> &'static str {
    if home_rewritten {
        "they include peer IP addresses, peer ids, contract keys and file paths; your \
         home directory is shown as ~ and user names in home and profile directories \
         (/home, /Users, /media, C:\\Users) as <user>, as are most other mentions of \
         your user name; other paths are sent as they are"
    } else {
        "they include peer IP addresses, peer ids, contract keys and file paths; user \
         names in home and profile directories (/home, /Users, /media, C:\\Users) are \
         shown as <user>, as are most other mentions of your user name; other paths \
         may contain your user name"
    }
}

/// Everything that leaves the machine is made safe here, on the one report
/// both `--local` and the upload use: the config is redacted
/// ([`redact_config`]), and user names are taken out of paths in every
/// free-text field the node or updater wrote ([`scrub_paths_with`]), since the
/// node logs its database and cache paths at INFO on every start. `homes`
/// are this user's home directory as spelled on this machine
/// ([`home_spellings`]). The user's own description is left as typed.
fn sanitize_report(report: &mut DiagnosticReport, homes: &[String], logins: &[String]) {
    report.config = report.config.as_deref().map(redact_config);
    let names = own_names(homes, logins);
    for text in [
        &mut report.logs.main_log,
        &mut report.logs.error_log,
        &mut report.logs.wrapper_log,
        &mut report.logs.logs_error,
        &mut report.network_status,
        &mut report.network_status_error,
        &mut report.auto_update_status,
    ]
    .into_iter()
    .flatten()
    {
        *text = scrub_paths_with(text, homes, &names);
    }
    // The config's keys are fixed and its values already redacted, so the
    // own-name pass would only mangle keys (`max-...` for a user `max`).
    if let Some(config) = report.config.as_mut() {
        *config = scrub_paths_with(config, homes, &[]);
    }
    report.home_rewritten = homes.iter().any(|home| usable_home(home).is_some());
    report.logs.main_log_size_bytes = report.logs.main_log.as_ref().map_or(0, |l| l.len() as u64);
    report.logs.error_log_size_bytes = report.logs.error_log.as_ref().map_or(0, |l| l.len() as u64);
}

/// The login names this process runs under, from the environment
/// (`USER`, `USERNAME`, `LOGNAME`, and `SUDO_USER` or `DOAS_USER` for a report
/// run under sudo or doas). The profile folder can differ from the login (`bob.CORP`, a
/// Microsoft account's `bobsm`), so the home alone does not name the user.
fn login_names() -> Vec<String> {
    ["USER", "USERNAME", "LOGNAME", "SUDO_USER", "DOAS_USER"]
        .iter()
        .filter_map(|var| std::env::var(var).ok())
        .filter(|name| !name.is_empty())
        .collect()
}

/// This user's home directory as logs can spell it: as `home_dir` reports it
/// and canonicalized (a symlinked home, or a Windows 8.3 / case variant).
fn home_spellings() -> Vec<String> {
    let Some(home) = dirs::home_dir() else {
        return Vec::new();
    };
    let mut spellings: Vec<String> = [Some(home.clone()), fs::canonicalize(&home).ok()]
        .into_iter()
        .flatten()
        .filter_map(|path| path.to_str().map(str::to_string))
        .collect();
    spellings.dedup();
    spellings
}

/// Whether `c` ends a path segment: a separator, quote, bracket, delimiter
/// or whitespace.
fn is_path_boundary(c: char) -> bool {
    c.is_whitespace()
        || matches!(
            c,
            '/' | '\\'
                | '"'
                | '\''
                | '`'
                | ','
                | ';'
                | ':'
                | '='
                | '|'
                | '('
                | ')'
                | '['
                | ']'
                | '{'
                | '}'
                | '<'
                | '>'
        )
}

/// Punctuation that ends a path when nothing but a boundary follows it, as
/// at the end of a sentence (`... in /home/al.`).
fn is_trailing_punctuation(c: char) -> bool {
    matches!(c, '.' | '!' | '?' | '*' | ',')
}

/// Whether a path segment ends where `rest` begins: at the end of the text,
/// a [`is_path_boundary`] character, or trailing punctuation followed by
/// either.
fn ends_segment(rest: &str) -> bool {
    let after_punctuation = rest.trim_start_matches(is_trailing_punctuation);
    after_punctuation
        .chars()
        .next()
        .is_none_or(is_path_boundary)
}

/// Length of the path segment at the start of `text`: up to the first
/// boundary, without trailing punctuation.
fn segment_len(text: &str) -> usize {
    let end = text.find(is_path_boundary).unwrap_or(text.len());
    text[..end].trim_end_matches(is_trailing_punctuation).len()
}

/// Whether an absolute path can start right after `before`: at the start
/// of the text, or after whitespace, a quote, `=` or an opening bracket.
/// Not after a letter or `/`, which would put it inside a URL or a deeper
/// path (`/var/root` is not the home `/root`).
fn starts_path(before: &str) -> bool {
    before.chars().next_back().is_none_or(|c| {
        c.is_whitespace()
            || matches!(
                c,
                '"' | '\'' | '`' | '=' | '(' | '[' | '{' | '<' | ',' | ';' | ':'
            )
    })
}

/// `home` without trailing separators, if it names a directory below the
/// root. `/`, `C:\` and `C:` give nothing to rewrite: every path would match.
fn usable_home(home: &str) -> Option<&str> {
    let home = home.trim_end_matches(['/', '\\']);
    let last_separator = home.rfind(['/', '\\'])?;
    (last_separator + 1 < home.len()).then_some(home)
}

/// Replaces `needle` with `replacement` where it is a whole path prefix: it
/// starts a path ([`starts_path`]) and ends a segment ([`ends_segment`]), so
/// `/home/al` matches neither inside `/home/alice` nor inside `/x/home/al`.
/// ASCII case-insensitive when `ignore_case` (Windows paths). With
/// `profile_end` (a home directly under `Users`, whose names can contain
/// spaces) the match ends only at [`ends_profile`], so home `C:\Users\John`
/// does not match the start of another account's `C:\Users\John Smith`.
fn replace_at_boundary(
    text: &str,
    needle: &str,
    replacement: &str,
    ignore_case: bool,
    profile_end: bool,
) -> String {
    let (haystack, needle_cmp) = if ignore_case {
        (text.to_ascii_lowercase(), needle.to_ascii_lowercase())
    } else {
        (text.to_string(), needle.to_string())
    };
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    let mut from = 0;
    while let Some(found) = haystack[from..].find(&needle_cmp) {
        let at = from + found;
        let end = at + needle_cmp.len();
        let ends = if profile_end {
            ends_profile(&text[end..], path_opener(&text[..at]))
        } else {
            ends_segment(&text[end..])
        };
        if starts_path(&text[..at]) && ends {
            out.push_str(&text[copied..at]);
            out.push_str(replacement);
            copied = end;
            from = end;
        } else {
            from = at + text[at..].chars().next().map_or(1, char::len_utf8);
        }
    }
    out.push_str(&text[copied..]);
    out
}

/// How a user name after a [`USER_DIRS`] prefix ends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum NameKind {
    /// A Unix login name: no spaces, ends at any path boundary
    /// ([`segment_len`]).
    Login,
    /// A macOS or Windows profile name, which can contain spaces: runs to
    /// the next separator ([`profile_len`]).
    Profile,
}

/// Where a [`USER_DIRS`] prefix counts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Anchor {
    /// Anywhere, including deeper in a path (`/var/home/x`, `D:\Users\x`).
    Anywhere,
    /// Only where it starts an absolute path, or follows a root known to
    /// hold user directories ([`follows_user_dir_root`]), so a URL's
    /// `/users/` or `/media/` is left alone.
    PathStart,
}

/// Which shared profile names a [`USER_DIRS`] entry exempts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Shared {
    /// None: every name is an account.
    None,
    /// `C:\Users`, or `/Users` (macOS) unless a drive letter precedes it.
    Users,
    /// `C:\Documents and Settings`.
    DocumentsAndSettings,
}

/// A directory whose next path segment is a user name.
struct UserDir {
    /// Lower-cased.
    prefix: &'static str,
    name: NameKind,
    anchor: Anchor,
    shared: Shared,
}

/// The directories whose next segment is a user name. The Windows ones
/// match at any escaping depth (`\Users\`, `\\Users\\`, `\\\\Users\\\\`):
/// each is found inside the others, and the separator run after it is
/// skipped. The `\/` entries are JSON with escaped slashes.
const USER_DIRS: &[UserDir] = &[
    UserDir {
        prefix: "/home/",
        name: NameKind::Login,
        anchor: Anchor::Anywhere,
        shared: Shared::None,
    },
    UserDir {
        prefix: "\\/home\\/",
        name: NameKind::Login,
        anchor: Anchor::Anywhere,
        shared: Shared::None,
    },
    UserDir {
        prefix: "/media/",
        name: NameKind::Login,
        anchor: Anchor::PathStart,
        shared: Shared::None,
    },
    UserDir {
        prefix: "\\/media\\/",
        name: NameKind::Login,
        anchor: Anchor::PathStart,
        shared: Shared::None,
    },
    UserDir {
        prefix: "/users/",
        name: NameKind::Profile,
        anchor: Anchor::PathStart,
        shared: Shared::Users,
    },
    UserDir {
        prefix: "\\/users\\/",
        name: NameKind::Profile,
        anchor: Anchor::PathStart,
        shared: Shared::Users,
    },
    UserDir {
        prefix: "\\users\\",
        name: NameKind::Profile,
        anchor: Anchor::Anywhere,
        shared: Shared::Users,
    },
    UserDir {
        prefix: "\\documents and settings\\",
        name: NameKind::Profile,
        anchor: Anchor::Anywhere,
        shared: Shared::DocumentsAndSettings,
    },
    UserDir {
        prefix: "/documents and settings/",
        name: NameKind::Profile,
        anchor: Anchor::Anywhere,
        shared: Shared::DocumentsAndSettings,
    },
    UserDir {
        prefix: "\\/documents and settings\\/",
        name: NameKind::Profile,
        anchor: Anchor::Anywhere,
        shared: Shared::DocumentsAndSettings,
    },
    UserDir {
        prefix: "\\home\\",
        name: NameKind::Login,
        anchor: Anchor::PathStart,
        shared: Shared::None,
    },
    UserDir {
        prefix: "\\docume~1\\",
        name: NameKind::Profile,
        anchor: Anchor::Anywhere,
        shared: Shared::DocumentsAndSettings,
    },
];

/// Profiles under `C:\Users` that Windows owns. An account with one of these
/// names gets a different folder (`Public.HOST`), so the whole name is never
/// a person's.
const WINDOWS_SHARED_PROFILES: &[&str] = &["public", "default", "default user", "all users"];

/// The one profile under macOS `/Users` that macOS owns. `Public` and
/// `Default` there can be real accounts, so they are removed.
const MACOS_SHARED_PROFILES: &[&str] = &["shared"];

/// Profiles under `C:\Documents and Settings` that Windows owns.
const XP_SHARED_PROFILES: &[&str] = &[
    "all users",
    "default user",
    "localservice",
    "networkservice",
];

/// The shared profile names exempt for `dir` when `before_lower` (the
/// lower-cased text before the prefix) precedes it.
fn shared_profiles(dir: &UserDir, before_lower: &str) -> &'static [&'static str] {
    match dir.shared {
        Shared::None => &[],
        Shared::DocumentsAndSettings => XP_SHARED_PROFILES,
        Shared::Users if dir.prefix.starts_with('\\') && !dir.prefix.starts_with("\\/") => {
            WINDOWS_SHARED_PROFILES
        }
        Shared::Users if ends_with_drive(before_lower) => WINDOWS_SHARED_PROFILES,
        Shared::Users => MACOS_SHARED_PROFILES,
    }
}

/// Whether `before` ends with a drive letter and colon (`C:`).
fn ends_with_drive(before: &str) -> bool {
    let bytes = before.as_bytes();
    bytes.len() >= 2
        && bytes[bytes.len() - 1] == b':'
        && bytes[bytes.len() - 2].is_ascii_alphabetic()
        && (bytes.len() == 2 || !bytes[bytes.len() - 3].is_ascii_alphanumeric())
}

/// Whether lower-cased `before` ends with a root that holds user
/// directories below it, though it is not where a path starts: a `file://`
/// URL, a WSL drive mount (`/mnt/c`), the macOS data volume, a mounted
/// macOS volume (`/Volumes/Macintosh HD`), or `/run` (`/run/media/<user>`),
/// each possibly with escaped slashes.
fn follows_user_dir_root(before_lower: &str) -> bool {
    // Only the end of the text matters; looking at all of it made each call
    // O(n), and a large log holds many URLs with `/media/` in them.
    let mut start = before_lower.len().saturating_sub(ROOT_LOOKBEHIND);
    while !before_lower.is_char_boundary(start) {
        start += 1;
    }
    let before = before_lower[start..].replace("\\/", "/");
    if before.ends_with("file://") {
        return true;
    }
    // A root that must itself start a path, so a URL's `/api/run` is not one.
    let rooted = |root: &str| before.strip_suffix(root).is_some_and(starts_path);
    if rooted("/run") || rooted("/system/volumes/data") {
        return true;
    }
    // A drive mount: WSL `/mnt/c`, Cygwin `/cygdrive/c`, MSYS `/c`.
    if let Some(drive) = before.strip_suffix(|c: char| c.is_ascii_alphabetic()) {
        if drive.ends_with("/mnt/") || drive.ends_with("/cygdrive/") {
            return true;
        }
        if let Some(rest) = drive.strip_suffix('/') {
            if starts_path(rest) {
                return true;
            }
        }
    }
    // A WSL distribution's share, `\\wsl.localhost\<distro>` or
    // `\\wsl$\<distro>`, at any escaping depth.
    let collapsed = collapse_backslashes(&before_lower[start..]);
    for root in ["\\wsl.localhost\\", "\\wsl$\\"] {
        if let Some(at) = collapsed.rfind(root) {
            let distro = &collapsed[at + root.len()..];
            if !distro.is_empty() && !distro.contains('\\') {
                return true;
            }
        }
    }
    // A mounted macOS volume, `/Volumes/<name>`.
    before.rfind("/volumes/").is_some_and(|at| {
        let name = &before[at + "/volumes/".len()..];
        !name.is_empty() && !name.contains('/') && starts_path(&before[..at])
    })
}

/// `text` with each run of backslashes reduced to one, so a path escaped
/// any number of times reads as written.
fn collapse_backslashes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if c != '\\' || !out.ends_with('\\') {
            out.push(c);
        }
    }
    out
}

/// How far [`follows_user_dir_root`] looks back for a root.
const ROOT_LOOKBEHIND: usize = 512;

/// Replaces the user-name segment after any [`USER_DIRS`] entry with
/// `<user>`, whoever's it is (the node may run as another account than the
/// one sending the report), matching the prefix case-insensitively. A
/// [`Anchor::PathStart`] entry counts only where it starts an absolute path
/// or follows a [`follows_user_dir_root`] root, so a URL's `/users/` is left
/// alone; the names [`shared_profiles`] exempts are kept. One pass: each
/// prefix's next hit is cached and only searched again once the scan passes
/// it.
fn scrub_user_segments(text: &str) -> String {
    let lower = text.to_ascii_lowercase();
    let find_from = |prefix: &str, from: usize| lower[from..].find(prefix).map(|i| from + i);
    let mut next: Vec<Option<usize>> = USER_DIRS.iter().map(|d| find_from(d.prefix, 0)).collect();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    let mut scan = 0;
    loop {
        for (hit, dir) in next.iter_mut().zip(USER_DIRS) {
            if hit.is_some_and(|at| at < scan) {
                *hit = find_from(dir.prefix, scan);
            }
        }
        let Some((index, at)) = next
            .iter()
            .enumerate()
            .filter_map(|(i, hit)| hit.map(|at| (i, at)))
            .min_by_key(|&(_, at)| at)
        else {
            break;
        };
        let dir = &USER_DIRS[index];
        // Past the prefix, and past any further separators (escaping).
        let name_start = at
            + dir.prefix.len()
            + text[at + dir.prefix.len()..]
                .find(|c| c != '\\' && c != '/')
                .unwrap_or(text.len() - at - dir.prefix.len());
        scan = at + 1;
        if dir.anchor == Anchor::PathStart
            && !starts_path(&text[..at])
            && !follows_user_dir_root(&lower[..at])
        {
            continue;
        }
        let name_len = match dir.name {
            NameKind::Login => segment_len(&text[name_start..]),
            NameKind::Profile => profile_len(&text[name_start..], path_opener(&text[..at])),
        };
        // Only a whole name is a shared profile: "Public Jones" is a user.
        let name = &lower[name_start..name_start + name_len];
        if name_len == 0 || shared_profiles(dir, &lower[..at]).contains(&name) {
            continue;
        }
        out.push_str(&text[copied..name_start]);
        out.push_str("<user>");
        copied = name_start + name_len;
        scan = copied;
    }
    out.push_str(&text[copied..]);
    out
}

/// Percent-encoded user directories (`%2Fhome%2F`, `%5CUsers%5C`), lower-
/// cased. A name there has no raw spaces (`%20`), so it ends at the next
/// encoded separator or quote, or at a raw boundary or URL delimiter.
const PERCENT_USER_DIRS: &[&str] = &[
    "%2fhome%2f",
    "%2fmedia%2f",
    "%2fusers%2f",
    "%5cusers%5c",
    "%5cdocuments%20and%20settings%5c",
];

/// Replaces the user name after any [`PERCENT_USER_DIRS`] entry with
/// `<user>`. Shared profile names are exempt as in [`scrub_user_segments`].
fn scrub_percent_encoded(text: &str) -> String {
    let lower = text.to_ascii_lowercase();
    let find_from = |prefix: &str, from: usize| lower[from..].find(prefix).map(|i| from + i);
    let mut next: Vec<Option<usize>> = PERCENT_USER_DIRS.iter().map(|p| find_from(p, 0)).collect();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    let mut scan = 0;
    loop {
        for (hit, prefix) in next.iter_mut().zip(PERCENT_USER_DIRS) {
            if hit.is_some_and(|at| at < scan) {
                *hit = find_from(prefix, scan);
            }
        }
        let Some((prefix, at)) = next
            .iter()
            .zip(PERCENT_USER_DIRS)
            .filter_map(|(hit, prefix)| hit.map(|at| (*prefix, at)))
            .min_by_key(|&(_, at)| at)
        else {
            break;
        };
        let mut name_start = at + prefix.len();
        while lower[name_start..].starts_with("%2f") || lower[name_start..].starts_with("%5c") {
            name_start += 3;
        }
        // Search for an encoded stop only up to the first raw one, so each
        // hit costs the length of the name and not of the rest of the text.
        let rest = &lower[name_start..];
        let raw_end = rest
            .find(|c: char| is_path_boundary(c) || matches!(c, '&' | '?' | '#'))
            .unwrap_or(rest.len());
        let name_len = ["%2f", "%5c", "%22"]
            .iter()
            .filter_map(|stop| rest[..raw_end].find(stop))
            .min()
            .unwrap_or(raw_end);
        scan = at + 1;
        let name = rest[..name_len].replace("%20", " ");
        let shared: &[&str] = match prefix {
            "%5cusers%5c" => WINDOWS_SHARED_PROFILES,
            "%2fusers%2f" if lower[..at].ends_with("%3a") => WINDOWS_SHARED_PROFILES,
            "%2fusers%2f" => MACOS_SHARED_PROFILES,
            "%5cdocuments%20and%20settings%5c" => XP_SHARED_PROFILES,
            _ => &[],
        };
        if name_len == 0 || shared.contains(&name.as_str()) {
            continue;
        }
        out.push_str(&text[copied..name_start]);
        out.push_str("<user>");
        copied = name_start + name_len;
        scan = copied;
    }
    out.push_str(&text[copied..]);
    out
}

/// Replaces `bob` in `~bob/...`, another account's home spelled with a
/// tilde, with `<user>`. Only where the `~` starts a path and the name
/// starts with a letter and is followed by a separator, so `~/x`, `~5/10`
/// and an 8.3 name's `~1\` are left alone.
fn scrub_tilde_users(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    for (at, _) in text.match_indices('~') {
        if at < copied || !starts_path(&text[..at]) {
            continue;
        }
        let rest = &text[at + 1..];
        if !rest.starts_with(char::is_alphabetic) {
            continue;
        }
        let len = rest
            .find(|c: char| !(c.is_alphanumeric() || matches!(c, '.' | '_' | '-')))
            .unwrap_or(rest.len());
        if !rest[len..].starts_with(['/', '\\']) {
            continue;
        }
        out.push_str(&text[copied..=at]);
        out.push_str("<user>");
        copied = at + 1 + len;
    }
    out.push_str(&text[copied..]);
    out
}

/// Account names too generic to remove from text: a service account named
/// `freenet` or `root` would otherwise blank words in every log line, and
/// these names identify no one.
const GENERIC_ACCOUNT_NAMES: &[&str] = &[
    "admin",
    "administrator",
    "app",
    "azureuser",
    "centos",
    "codespace",
    "core",
    "daemon",
    "data",
    "debian",
    "deck",
    "default",
    "docker",
    "fedora",
    "freenet",
    "guest",
    "home",
    "local",
    "localservice",
    "networkservice",
    "node",
    "nobody",
    "opc",
    "owner",
    "pi",
    "public",
    "root",
    "runner",
    "service",
    "shared",
    "system",
    "systemprofile",
    "test",
    "ubuntu",
    "user",
    "users",
    "vagrant",
    "www",
];

/// This user's names: the last component of each of `homes` that sits
/// directly under a user directory (`/home/x`, `/Users/x`, `C:\Users\x`; a
/// home such as `/tmp` or `/var/empty` names no one), and each of `logins`.
/// Kept when at least three characters, not all digits and not
/// [`GENERIC_ACCOUNT_NAMES`].
fn own_names(homes: &[String], logins: &[String]) -> Vec<String> {
    let from_homes = homes
        .iter()
        .filter_map(|home| usable_home(home))
        .filter_map(|home| {
            let mut parts = home.rsplit(['/', '\\']);
            let name = parts.next()?;
            let parent = parts.next()?.to_ascii_lowercase();
            ["home", "users", "documents and settings"]
                .contains(&parent.as_str())
                .then_some(name)
        });
    let mut names: Vec<String> = from_homes
        .chain(logins.iter().map(String::as_str))
        .map(str::to_ascii_lowercase)
        .filter(|name| {
            name.chars().count() >= 3
                && !name.chars().all(|c| c.is_ascii_digit())
                && !GENERIC_ACCOUNT_NAMES.contains(&name.as_str())
        })
        .collect();
    names.sort();
    names.dedup();
    names
}

/// Whether `c` joins a name to a longer identifier, so the match is not the
/// name on its own: a letter, digit, `_` or `-` (`max-connections`,
/// `freenet-core`). A single `:` does not (`user:bob`, `bob:x:1000`); a
/// Rust path's `::` does ([`joined_by_path_separator`]).
fn joins_identifier(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '-')
}

/// Whether a Rust path separator `::` adjoins a match: `before` (the text
/// before it) ends with one, or `after` (the text after it) starts with one
/// (`crate::max`, `max::Config`).
fn joined_by_path_separator(before: &str, after: &str) -> bool {
    before.ends_with("::") || after.starts_with("::")
}

/// Replaces each of `names` (lower-cased) where it appears on its own
/// ([`joins_identifier`]), ASCII case-insensitively, with `<user>`: this
/// user's name outside a path, as in `running as alice` or `CORP\alice`.
fn scrub_own_names(text: &str, names: &[String]) -> String {
    let mut out = text.to_string();
    for name in names {
        let lower = out.to_ascii_lowercase();
        let mut next = String::with_capacity(out.len());
        let mut copied = 0;
        for (at, _) in lower.match_indices(name.as_str()) {
            let end = at + name.len();
            let before_ok = out[..at]
                .chars()
                .next_back()
                .is_none_or(|c| !joins_identifier(c));
            // A name followed by `=` is a key (`max=10`), not a value.
            let after_ok = out[end..]
                .chars()
                .next()
                .is_none_or(|c| !joins_identifier(c) && c != '=');
            let in_path = joined_by_path_separator(&out[..at], &out[end..]);
            if at < copied || !before_ok || !after_ok || in_path {
                continue;
            }
            next.push_str(&out[copied..at]);
            next.push_str("<user>");
            copied = end;
        }
        next.push_str(&out[copied..]);
        out = next;
    }
    out
}

/// The quote or bracket that opened the path ending at the end of `before`,
/// if any: the character just before the path's first character, looking
/// back at most 512 characters.
fn path_opener(before: &str) -> Option<char> {
    before
        .chars()
        .rev()
        .take(512)
        .find(|&c| {
            c.is_whitespace()
                || matches!(
                    c,
                    '"' | '\'' | '`' | '=' | '(' | '[' | '{' | '<' | ',' | ';'
                )
        })
        .filter(|c| matches!(c, '"' | '\'' | '`' | '(' | '[' | '{' | '<'))
}

/// Length of a macOS or Windows profile name at the start of `text`. Spaces
/// are part of it: it runs to the next path separator. With no separator
/// first, it runs to the character closing `opener` (the quote or bracket
/// the path began with), a double quote, or the end of the line, and then
/// trailing whitespace and punctuation are not part of it.
fn profile_len(text: &str, opener: Option<char>) -> usize {
    let closer = opener.map(|c| match c {
        '(' => ')',
        '[' => ']',
        '{' => '}',
        '<' => '>',
        quote => quote,
    });
    let stop = text
        .find(|c: char| matches!(c, '/' | '\\' | '"' | '\n' | '\r') || Some(c) == closer)
        .unwrap_or(text.len());
    if text[stop..].starts_with(['/', '\\']) {
        return stop;
    }
    text[..stop]
        .trim_end_matches(|c: char| c.is_whitespace() || is_trailing_punctuation(c))
        .len()
}

/// `text` with user names taken out of paths: each of `homes` that names a
/// directory ([`usable_home`]) becomes `~` where it is a whole path prefix,
/// in the spellings a log can carry it (as is, `\` doubled, `/` separators;
/// case-insensitively for a Windows path), longest first so a home that is
/// a prefix of another spelling cannot split it; then any other user's
/// name under [`USER_DIRS`] (also percent-encoded, and as `~name/`) becomes
/// `<user>`, and so does this user's own name ([`own_names`]) wherever it
/// stands on its own.
/// `names` are the own names to remove ([`own_names`]); `&[]` for none.
fn scrub_paths_with(text: &str, homes: &[String], names: &[String]) -> String {
    let mut spellings: Vec<(String, bool, bool)> = Vec::new();
    for home in homes.iter().filter_map(|home| usable_home(home)) {
        let windows = home.contains('\\') || home.as_bytes().get(1) == Some(&b':');
        let profile = is_profile_home(home);
        spellings.push((home.to_string(), windows, profile));
        if home.contains('\\') {
            spellings.push((home.replace('\\', "\\\\"), windows, profile));
            spellings.push((home.replace('\\', "/"), windows, profile));
        }
    }
    spellings.sort_by_key(|(spelling, _, _)| std::cmp::Reverse(spelling.len()));
    let mut out = text.to_string();
    for (spelling, windows, profile) in spellings {
        out = replace_at_boundary(&out, &spelling, "~", windows, profile);
    }
    let out = scrub_tilde_users(&scrub_percent_encoded(&scrub_user_segments(&out)));
    scrub_own_names(&out, names)
}

/// Whether `home`'s last component sits directly under a `Users`
/// directory (macOS `/Users/x`, Windows `C:\Users\x`), where profile names
/// can contain spaces.
fn is_profile_home(home: &str) -> bool {
    let parent = home
        .rfind(['/', '\\'])
        .map_or("", |i| home[..i].trim_end_matches(['/', '\\']));
    let lower = parent.to_ascii_lowercase();
    lower.ends_with("users") && lower[..lower.len() - "users".len()].ends_with(['/', '\\'])
}

/// Whether a profile name ends where `rest` begins: at the end of the text
/// or line, a path separator, a quote, or the bracket closing `opener`.
/// Not at a space or punctuation, which can be part of the name.
fn ends_profile(rest: &str, opener: Option<char>) -> bool {
    let closer = match opener {
        Some('(') => Some(')'),
        Some('[') => Some(']'),
        Some('{') => Some('}'),
        Some('<') => Some('>'),
        _ => None,
    };
    rest.chars().next().is_none_or(|c| {
        matches!(c, '/' | '\\' | '"' | '\'' | '`' | '\n' | '\r') || Some(c) == closer
    })
}

/// Context for a failed send, with the trust summary only when it explains the
/// failure (see `OsTrustSummary::explaining`).
fn upload_send_error(error: reqwest::Error, os_trust: &OsTrustSummary) -> anyhow::Error {
    let message = upload_failure_message(os_trust.explaining(&error));
    anyhow::Error::new(error).context(message)
}

fn upload_failure_message(os_trust: Option<&OsTrustSummary>) -> String {
    match os_trust {
        Some(summary) => format!("Failed to upload report ({summary}). {SEND_LOCALLY_HINT}"),
        None => format!("Failed to upload report. {SEND_LOCALLY_HINT}"),
    }
}

/// Upper bound on how much of a response body is read. The real reply is a few
/// bytes of JSON; only the first [`MAX_ERROR_BODY_CHARS`] of an error are shown.
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

/// Reads at most [`MAX_RESPONSE_BYTES`] of the body, returning what arrived
/// and the error that ended the read early, if one did.
async fn read_capped(response: &mut reqwest::Response) -> (Vec<u8>, Option<reqwest::Error>) {
    let mut raw = Vec::new();
    while raw.len() < MAX_RESPONSE_BYTES {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let room = MAX_RESPONSE_BYTES - raw.len();
                raw.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            Ok(None) => break,
            Err(error) => return (raw, Some(error)),
        }
    }
    (raw, None)
}

/// Report codes are short ASCII tokens (six characters from the server).
fn validated_report_code(code: &str) -> Result<&str> {
    anyhow::ensure!(
        (4..=32).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_alphanumeric()),
        "the server returned an unexpected report code"
    );
    Ok(code)
}

/// Maximum characters of an HTTP error body shown to the user.
const MAX_ERROR_BODY_CHARS: usize = 500;

/// Makes a server- or proxy-sent error body safe and short enough to print: a
/// block page can be a whole HTML document, and its bytes must not drive the
/// terminal (escape sequences, line breaks that fake extra output, bidi
/// overrides), so it is shown as one plain line with runs of spaces collapsed.
pub(super) fn printable_error_body(body: &str) -> String {
    let mut after_space = false;
    // Bounded: the body comes from `read_capped` (at most 64 KiB of bytes).
    let cleaned: String = body
        .chars()
        .filter_map(|c| match c {
            '\n' | '\t' | '\r' | '\u{2028}' | '\u{2029}' | ' ' => Some(' '),
            // Format characters (category Cf) that reorder or hide text, which
            // `is_control` (Cc only) lets through.
            '\u{00AD}'
            | '\u{061C}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{FEFF}'
            | '\u{E0000}'..='\u{E007F}' => None,
            c if c.is_control() => None,
            c => Some(c),
        })
        .filter(|&c| {
            let repeated = c == ' ' && after_space;
            after_space = c == ' ';
            !repeated
        })
        .collect();
    // Trimmed after stripping, so a dropped character next to the edge cannot
    // leave a stray space, nor count as text that was cut off.
    let mut chars = cleaned.trim().chars();
    let mut shown: String = chars.by_ref().take(MAX_ERROR_BODY_CHARS).collect();
    if chars.next().is_some() {
        shown.push('…');
    }
    shown
}

/// How many log collection failures the report spells out; the rest are
/// counted. Every rotated file fails the same way when permissions are wrong.
const MAX_LOG_PROBLEMS: usize = 3;

/// What went wrong while collecting logs, for [`LogContents::logs_error`].
#[derive(Default)]
struct LogProblems(Vec<String>);

impl LogProblems {
    /// Records `problem` once: each log prefix lists the same directory.
    fn push(&mut self, problem: String) {
        if !self.0.contains(&problem) {
            self.0.push(problem);
        }
    }

    fn failed(&mut self, action: &str, path: &Path, error: &io::Error) {
        self.push(format!("cannot {action} {}: {error}", path.display()));
    }

    fn into_message(self) -> Option<String> {
        let more = self.0.len().saturating_sub(MAX_LOG_PROBLEMS);
        let shown: Vec<_> = self.0.into_iter().take(MAX_LOG_PROBLEMS).collect();
        let mut message = (!shown.is_empty()).then(|| shown.join("; "))?;
        if more > 0 {
            message.push_str(&format!("; and {more} more"));
        }
        Some(message)
    }
}

/// Find log files matching the given prefix.
/// Supports both legacy format (freenet.log) and rolling format (freenet.YYYY-MM-DD.log).
/// Returns files sorted by modification time (newest first).
fn find_log_files(log_dir: &PathBuf, prefix: &str, problems: &mut LogProblems) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let listing = fs::read_dir(log_dir);

    // Check for legacy file first
    let legacy_path = log_dir.join(format!("{}.log", prefix));
    match legacy_path.try_exists() {
        Ok(true) => files.push(legacy_path),
        Ok(false) => {}
        // When the directory cannot be listed, that error says it all.
        Err(error) if listing.is_ok() => problems.failed("stat", &legacy_path, &error),
        Err(_) => {}
    }

    // Look for rolling log files (freenet.YYYY-MM-DD.log or freenet.YYYY-MM-DD-HH.log pattern)
    match listing {
        Ok(entries) => {
            for entry in entries {
                let path = match entry {
                    Ok(entry) => entry.path(),
                    Err(error) => {
                        problems.failed("list log directory", log_dir, &error);
                        continue;
                    }
                };
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    // Match pattern: prefix.YYYY-MM-DD.log (daily) or prefix.YYYY-MM-DD-HH.log (hourly)
                    if name.starts_with(prefix)
                        && name.ends_with(".log")
                        && name.len() > prefix.len() + 5
                    {
                        // Check if it has a date pattern (daily: 11 chars, hourly: 14 chars)
                        let middle = &name[prefix.len()..name.len() - 4];
                        if middle.starts_with('.') && (middle.len() == 11 || middle.len() == 14) {
                            // .YYYY-MM-DD or .YYYY-MM-DD-HH
                            files.push(path);
                        }
                    }
                }
            }
        }
        Err(error) => problems.failed("list log directory", log_dir, &error),
    }

    // Sort by modification time, newest first
    files.sort_by(|a, b| {
        let a_time = fs::metadata(a).and_then(|m| m.modified()).ok();
        let b_time = fs::metadata(b).and_then(|m| m.modified()).ok();
        b_time.cmp(&a_time)
    });

    files
}

/// The last `max_bytes` of the newest service wrapper log
/// (`freenet-wrapper.YYYY-MM-DD.log`), starting at a line boundary, or `None`
/// when there is none.
fn read_wrapper_log_tail(
    log_dir: &PathBuf,
    max_bytes: usize,
    problems: &mut LogProblems,
) -> Option<String> {
    let newest = find_log_files(log_dir, "freenet-wrapper", problems)
        .into_iter()
        .next()?;
    let bytes = fs::read(&newest)
        .map_err(|error| problems.failed("read", &newest, &error))
        .ok()?;
    let start = bytes.len().saturating_sub(max_bytes);
    let tail = &bytes[start..];
    let tail = match (start > 0, tail.iter().position(|&b| b == b'\n')) {
        (true, Some(newline)) => &tail[newline + 1..],
        _ => tail,
    };
    (!tail.is_empty()).then(|| String::from_utf8_lossy(tail).into_owned())
}

/// Read and merge multiple log files, filtering to the last 30 minutes.
/// Returns (merged_content, total_original_size).
/// Applies MAX_TOTAL_LOG_SIZE limit, keeping most recent entries if exceeded.
fn read_and_merge_log_files(
    files: &[PathBuf],
    problems: &mut LogProblems,
) -> (Option<String>, u64) {
    if files.is_empty() {
        return (None, 0);
    }

    let mut total_original_size = 0u64;
    let mut all_content = Vec::new();

    // Process files in reverse order (oldest first) so merged string is chronological.
    // This way, most recent entries are at the end, and truncating from the beginning
    // preserves the most recent (most relevant) logs.
    for file in files.iter().rev() {
        let (content, size) = read_log_file(file, problems);
        total_original_size += size;
        if let Some(content) = content {
            all_content.push(content);
        }
    }

    if all_content.is_empty() {
        return (None, total_original_size);
    }

    let merged = all_content.join("\n");

    // If total size exceeds limit, truncate from beginning to keep most recent logs
    let result = if merged.len() > MAX_TOTAL_LOG_SIZE {
        let skip_bytes = merged.len() - MAX_TOTAL_LOG_SIZE;
        // Find a safe UTF-8 boundary, then find the next newline to avoid cutting mid-line
        let safe_skip = merged
            .char_indices()
            .take_while(|(i, _)| *i <= skip_bytes)
            .last()
            .map(|(i, _)| i)
            .unwrap_or(0);
        let truncate_at = merged[safe_skip..]
            .find('\n')
            .map(|pos| safe_skip + pos + 1)
            .unwrap_or(safe_skip);
        format!(
            "[... {} bytes truncated to fit size limit ...]\n{}",
            truncate_at,
            &merged[truncate_at..]
        )
    } else {
        merged
    };

    (Some(result), total_original_size)
}

/// Read log file, filtering to entries from the last 30 minutes.
/// Returns (filtered_content, original_file_size).
///
/// If the file contains no parseable timestamps (e.g., panic backtraces,
/// stderr output), the entire file is included so that crash diagnostics
/// are never silently discarded.
fn read_log_file(path: &PathBuf, problems: &mut LogProblems) -> (Option<String>, u64) {
    let metadata = match fs::metadata(path) {
        Ok(m) => m,
        Err(error) => {
            problems.failed("stat", path, &error);
            return (None, 0);
        }
    };
    let original_size = metadata.len();

    let file = match fs::File::open(path) {
        Ok(f) => f,
        Err(error) => {
            problems.failed("open", path, &error);
            return (None, original_size);
        }
    };

    let cutoff = Utc::now() - Duration::minutes(LOG_RETENTION_MINUTES);

    let reader = BufReader::new(file);
    let mut filtered_lines = Vec::new();
    let mut all_lines = Vec::new();
    let mut include_line = false;
    let mut any_timestamp_found = false;

    for line in reader.lines() {
        let line = match line {
            Ok(l) => l,
            // A line that is not UTF-8 is consumed, so the next one can be read.
            Err(error) if error.kind() == io::ErrorKind::InvalidData => continue,
            // Any other error can repeat forever without advancing.
            Err(error) => {
                problems.failed("read", path, &error);
                break;
            }
        };

        // Try to extract timestamp from this line
        // Log format: optional ANSI codes, then ISO 8601 timestamp like 2025-12-26T17:28:28.636476Z
        if let Some(ts) = extract_timestamp(&line) {
            if let Ok(parsed) = DateTime::parse_from_rfc3339(&ts)
                .map(|dt| dt.with_timezone(&Utc))
                .or_else(|_| ts.parse::<DateTime<Utc>>())
            {
                any_timestamp_found = true;
                include_line = parsed >= cutoff;
            }
        }

        // Truncate very long lines (e.g., delegates logging full state as byte arrays)
        let line = if line.len() > MAX_LINE_LENGTH {
            let truncate_at = line
                .char_indices()
                .take_while(|(i, _)| *i < MAX_LINE_LENGTH)
                .last()
                .map(|(i, c)| i + c.len_utf8())
                .unwrap_or(0);
            format!(
                "{}... [truncated, {} total bytes]",
                &line[..truncate_at],
                line.len()
            )
        } else {
            line
        };

        // Track all lines in case we need to fall back to unfiltered content
        all_lines.push(line.clone());

        // Include this line if we're within the time window
        // (lines without timestamps inherit the state from the previous timestamped line)
        if include_line {
            filtered_lines.push(line);
        }
    }

    // If no timestamps were found, include all lines — the file likely contains
    // panic backtraces or other non-timestamped output that is critical for debugging.
    let result_lines = if !any_timestamp_found && !all_lines.is_empty() {
        all_lines
    } else {
        filtered_lines
    };

    if result_lines.is_empty() {
        (None, original_size)
    } else {
        (Some(result_lines.join("\n")), original_size)
    }
}

/// Extract ISO 8601 timestamp from a log line.
/// Handles ANSI escape codes that may surround the timestamp.
fn extract_timestamp(line: &str) -> Option<String> {
    // Skip any leading ANSI escape sequences
    let mut chars = line.chars().peekable();
    while chars.peek() == Some(&'\x1b') {
        // Skip escape sequence: ESC [ ... m
        chars.next(); // ESC
        if chars.next() != Some('[') {
            break;
        }
        for c in chars.by_ref() {
            if c == 'm' {
                break;
            }
        }
    }

    // Collect remaining string and look for timestamp pattern
    let remaining: String = chars.collect();

    // Look for YYYY-MM-DDTHH:MM:SS pattern
    if remaining.len() < 19 {
        return None;
    }

    // Check if it starts with a valid timestamp format
    let potential = &remaining[..remaining.floor_char_boundary(30)];
    if potential.len() >= 19
        && potential.chars().nth(4) == Some('-')
        && potential.chars().nth(7) == Some('-')
        && potential.chars().nth(10) == Some('T')
        && potential.chars().nth(13) == Some(':')
        && potential.chars().nth(16) == Some(':')
    {
        // Find the end of the timestamp (up to Z or space or ANSI escape)
        let end = potential.find([' ', '\x1b']).unwrap_or(potential.len());
        let ts = &potential[..end];
        // Ensure it ends with Z for RFC3339 compatibility
        if ts.ends_with('Z') {
            return Some(ts.to_string());
        } else {
            // Add Z if missing (some formats omit it)
            return Some(format!("{}Z", ts));
        }
    }

    None
}

/// Parse the WebSocket API port from config TOML content.
fn parse_ws_port_from_config(config: &str) -> Option<u16> {
    // Look for [ws_api] section with port
    // Format: [ws_api]\n...\nws-api-port = 7509
    // or just: ws-api-port = 7509
    for line in config.lines() {
        let line = line.trim();
        if line.starts_with("ws-api-port") || line.starts_with("ws_api_port") {
            if let Some(value) = line.split('=').nth(1) {
                if let Ok(port) = value.trim().parse::<u16>() {
                    return Some(port);
                }
            }
        }
    }
    None
}

/// Attempt the diagnostics query against each loopback host in order, with
/// a bounded number of retries on timeout. Returns the serialized
/// diagnostics on success, or a concatenated error string describing every
/// attempt on failure.
///
/// Retries are timeout-only: connection-refused errors are reported
/// immediately since they indicate the node is not running on that host.
///
/// The `per_attempt_timeout` parameter exists for tests; production callers
/// pass `Duration::from_secs(WS_TIMEOUT_SECS)`. Worst-case duration is
/// `LOOPBACK_HOSTS.len() * (retry_attempts + 1) * per_attempt_timeout`.
async fn query_with_fallback(
    port: u16,
    retry_attempts: u32,
    per_attempt_timeout: StdDuration,
) -> Result<String, String> {
    let mut errors: Vec<String> = Vec::new();
    let total_attempts = retry_attempts.saturating_add(1);

    for host in LOOPBACK_HOSTS {
        for attempt in 0..total_attempts {
            match tokio::time::timeout(per_attempt_timeout, query_node_diagnostics(host, port))
                .await
            {
                Ok(Ok(diag)) => return Ok(diag),
                Ok(Err(e)) => {
                    // Connection-level failure (refused, no route, etc.).
                    // Don't retry the same host: the error won't change.
                    errors.push(format!("{host}:{port}: {e:#}"));
                    break;
                }
                Err(_) => {
                    errors.push(format!(
                        "{host}:{port}: timed out after {:?} (attempt {}/{})",
                        per_attempt_timeout,
                        attempt + 1,
                        total_attempts
                    ));
                }
            }
        }
    }

    Err(errors.join("; "))
}

/// Query the node for diagnostics via WebSocket API.
async fn query_node_diagnostics(host: &str, port: u16) -> Result<String> {
    let url = format!("ws://{host}:{port}/v1/contract/command?encodingProtocol=native");

    let (stream, _) = connect_async(&url)
        .await
        .context("Failed to connect to node WebSocket API")?;

    let mut client = WebApi::start(stream);

    // Query for full node diagnostics
    let config = NodeDiagnosticsConfig {
        include_node_info: true,
        include_network_info: true,
        include_subscriptions: true,
        contract_keys: vec![],
        include_system_metrics: true,
        include_detailed_peer_info: true,
        include_subscriber_peer_ids: false,
    };

    client
        .send(ClientRequest::NodeQueries(NodeQuery::NodeDiagnostics {
            config,
        }))
        .await
        .context("Failed to send diagnostics query")?;

    let response = client
        .recv()
        .await
        .context("Failed to receive diagnostics response")?;

    // Close connection gracefully; ignore errors since we're done
    let _disconnect = client.send(ClientRequest::Disconnect { cause: None }).await;

    match response {
        HostResponse::QueryResponse(QueryResponse::NodeDiagnostics(diag)) => {
            diagnostics_to_json(&diag)
        }
        HostResponse::ContractResponse(_)
        | HostResponse::DelegateResponse { .. }
        | HostResponse::QueryResponse(_)
        | HostResponse::Ok
        | _ => anyhow::bail!("Unexpected response from node"),
    }
}

/// Serialize `NodeDiagnosticsResponse` to JSON for the report payload.
///
/// Since freenet-stdlib 0.8.0 (`fix!: stringify
/// NodeDiagnosticsResponse.contract_states keys`, freenet-stdlib#70),
/// `contract_states` is keyed by `String`, so the whole struct serializes
/// natively with `serde_json` — no manual key stringification is needed.
/// This previously had to rebuild `contract_states` by hand because the map
/// was keyed by `ContractKey`, whose derived `Serialize` emits a struct and
/// `serde_json` rejects non-string JSON map keys (freenet/freenet-core#3987).
fn diagnostics_to_json(diag: &NodeDiagnosticsResponse) -> Result<String> {
    serde_json::to_string_pretty(diag).context("Failed to serialize diagnostics")
}

fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;

    if bytes >= MB {
        format!("{:.1} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.1} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} bytes", bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use freenet::config::report_redaction::SAFE_CONFIG_KEYS;

    /// tests/tls_native_roots.rs proves `add_os_root_certificates` makes a
    /// client trust a TLS-intercepting proxy's CA, and that the real rejection
    /// is what `OsTrustSummary::explaining` recognises. This pins the wiring in
    /// the binary, which no test can reach over TLS: without it, uploads fail
    /// behind such proxies with `UnknownIssuer` and those tests stay green.
    #[test]
    fn upload_client_is_built_with_os_root_certificates() {
        // CRLF-normalised for a Windows checkout, so the `\n` anchors match.
        let src = &include_str!("report.rs").replace("\r\n", "\n");
        // Production hands the upload a fresh builder (tests pass one that
        // ignores proxy settings)...
        let entry = item_code(src, "    async fn upload_report(", "\n    }\n");
        assert!(
            entry.contains("self.upload_report_with(report,reqwest::Client::builder())"),
            "upload_report must start from a fresh client builder"
        );
        let code = item_code(src, "    async fn upload_report_with(", "\n    }\n");
        // ...which gets the OS roots. Built with concat! so this file's own
        // text never contains the needle.
        let helper_call = concat!("let(builder,os_trust)=add_os_root", "_certificates(base.");
        assert!(
            code.contains(helper_call),
            "the upload must build its client with add_os_root_certificates"
        );
        // ...and that builder must be the one that POSTs: one client, built
        // from it, with no second client or builder to replace it.
        assert!(code.contains("letclient=builder.build().with_context("));
        assert_eq!(code.matches("letclient").count(), 1, "a second client");
        assert_eq!(code.matches("Client::").count(), 0, "a second client");
        assert_eq!(
            code.matches("ClientBuilder").count(),
            1,
            "a second builder (the one expected is the `base` parameter)"
        );
        assert!(!code.contains("builder="), "the builder replaced");
        assert!(code.contains("client.post("));
        assert!(
            code.contains("upload_send_error(error,&os_trust)"),
            "send failures lose the trust summary"
        );
        let send_error = item_code(src, "fn upload_send_error(", "\n}\n");
        assert!(
            send_error.contains("upload_failure_message(os_trust.explaining(&error))"),
            "the summary is no longer chosen by OsTrustSummary::explaining"
        );
    }

    /// Code-only text of the item starting at `signature` (outside the test
    /// module): comment lines dropped and whitespace removed, so a rustfmt
    /// reflow cannot break or satisfy a pin.
    fn item_code(src: &str, signature: &str, end: &str) -> String {
        let tests_at = src.find("#[cfg(test)]").expect("test module marker");
        let start = src
            .find(signature)
            .unwrap_or_else(|| panic!("`{signature}` moved; update this pin"));
        assert!(start < tests_at, "`{signature}` matched inside the tests");
        let len = src[start..].find(end).expect("end of item");
        src[start..start + len]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .flat_map(str::chars)
            .filter(|c| !c.is_whitespace())
            .collect()
    }

    fn sample_report() -> DiagnosticReport {
        DiagnosticReport {
            client_timestamp: "2025-01-01T00:00:00Z".to_string(),
            system_info: SystemInfo {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                hostname: "test".to_string(),
            },
            version_info: VersionInfo {
                version: "0.1.0".to_string(),
                git_commit: "abc123".to_string(),
                git_dirty: false,
                build_timestamp: "2025-01-01".to_string(),
            },
            logs: LogContents {
                main_log: None,
                error_log: None,
                main_log_size_bytes: 0,
                error_log_size_bytes: 0,
                main_log_original_size_bytes: 0,
                error_log_original_size_bytes: 0,
                wrapper_log: None,
                logs_error: None,
            },
            config: None,
            network_status: None,
            network_status_error: None,
            auto_update_status: None,
            user_message: None,
            home_rewritten: false,
        }
    }

    /// Runs the real upload against a local server answering with `status` and
    /// `body`. Plain HTTP, so it covers everything after the TLS handshake;
    /// proxy settings in the environment are ignored so they cannot intercept.
    async fn upload_against(status: u16, body: String) -> Result<()> {
        use httptest::{Expectation, Server, matchers::request, responders::status_code};
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/api/reports"))
                .respond_with(status_code(status).body(body)),
        );
        let command = ReportCommand {
            local: None,
            message: None,
            no_message: true,
            server: server.url("/api/reports").to_string(),
            yes: false,
        };
        command
            .upload_report_with(&sample_report(), reqwest::Client::builder().no_proxy())
            .await
    }

    /// #6779: on a machine that has only run `freenet local`, the report
    /// collects the local node's own config, so its port is probed.
    #[test]
    fn collect_config_reads_the_local_file_without_a_shared_one() {
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path().join(freenet::config::LOCAL_CONFIG_SUBDIR);
        std::fs::create_dir_all(&local).unwrap();
        std::fs::write(
            local.join("config.toml"),
            "mode = \"local\"\nws-api-port = 7510\n",
        )
        .unwrap();
        let command = ReportCommand {
            local: None,
            message: None,
            no_message: true,
            server: String::new(),
            yes: false,
        };
        let content = command
            .collect_config(dir.path())
            .expect("the local file is collected");
        assert!(content.contains("ws-api-port = 7510"), "{content}");

        // With a service's shared file present, that one is collected.
        std::fs::write(
            dir.path().join("config.toml"),
            "mode = \"network\"\nws-api-port = 7509\n",
        )
        .unwrap();
        let content = command.collect_config(dir.path()).unwrap();
        assert!(content.contains("ws-api-port = 7509"), "{content}");
    }

    /// The upload reads its reply through the cap. Leading whitespace is valid
    /// JSON, so only a capped read can fail on this reply.
    #[tokio::test]
    async fn upload_reads_the_reply_through_the_cap() {
        let padded = format!("{}{{\"code\":\"Q69UF2\"}}", " ".repeat(MAX_RESPONSE_BYTES));
        let error = upload_against(200, padded)
            .await
            .expect_err("the reply lies beyond the cap");
        assert_eq!(
            error.to_string(),
            format!("Failed to parse upload response. {SEND_LOCALLY_HINT}")
        );
    }

    /// Serves one reply whose body stops short of its Content-Length, then
    /// hangs up, so reading the reply fails part-way.
    async fn truncated_reply_server(status_line: &'static str, partial: &'static str) -> String {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/api/reports", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = tokio::io::BufReader::new(stream);
            // Take the whole request first, so the client is reading the reply
            // (not still sending) when the connection drops.
            let mut length = 0;
            loop {
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut request_body = vec![0; length];
            stream.read_exact(&mut request_body).await.unwrap();
            let reply = format!(
                "{status_line}\r\ncontent-length: {}\r\n\r\n{partial}",
                partial.len() + 100
            );
            stream.get_mut().write_all(reply.as_bytes()).await.unwrap();
        });
        url
    }

    async fn upload_to(url: String) -> Result<()> {
        let command = ReportCommand {
            local: None,
            message: None,
            no_message: true,
            server: url,
            yes: false,
        };
        command
            .upload_report_with(&sample_report(), reqwest::Client::builder().no_proxy())
            .await
    }

    /// Even with the whole code received, a reply that breaks off is reported
    /// as a failed read, not accepted or blamed on the reply's format.
    #[tokio::test]
    async fn upload_reports_a_reply_that_breaks_off() {
        let url = truncated_reply_server("HTTP/1.1 200 OK", r#"{"code":"Q69UF2"}"#).await;
        let error = upload_to(url)
            .await
            .expect_err("a broken-off reply is not a success");
        assert_eq!(
            error.to_string(),
            format!("Failed to read upload response. {SEND_LOCALLY_HINT}")
        );
    }

    /// For an error status, whatever arrived is still shown.
    #[tokio::test]
    async fn upload_shows_what_arrived_of_an_error_page_that_breaks_off() {
        let url = truncated_reply_server("HTTP/1.1 403 Forbidden", "Blocked by policy").await;
        let error = upload_to(url).await.expect_err("a 403 fails the upload");
        assert_eq!(
            error.to_string(),
            format!("Upload failed: 403 Forbidden - Blocked by policy. {SEND_LOCALLY_HINT}")
        );
    }

    #[tokio::test]
    async fn upload_accepts_a_valid_code() {
        upload_against(200, r#"{"code":"Q69UF2"}"#.into())
            .await
            .expect("a well-formed reply is accepted");
    }

    #[tokio::test]
    async fn upload_failure_shows_a_capped_sanitised_body_and_the_hint() {
        let page = format!(
            "\u{1b}[2J<html>\n  <body>{}</body>",
            "x".repeat(MAX_RESPONSE_BYTES * 2)
        );
        let error = upload_against(403, page)
            .await
            .expect_err("a 403 fails the upload")
            .to_string();
        assert!(!error.contains('\u{1b}'), "{error}");
        assert!(
            error.starts_with("Upload failed: 403 Forbidden - [2J<html> <body>xxx"),
            "{error}"
        );
        assert!(error.contains("…."), "truncation not marked: {error}");
        assert!(error.ends_with(SEND_LOCALLY_HINT), "{error}");
    }

    #[tokio::test]
    async fn upload_rejects_a_code_that_could_drive_the_terminal() {
        let error = upload_against(200, r#"{"code":"\u001b]0;x\u0007"}"#.into())
            .await
            .expect_err("an escape sequence is not a report code");
        assert_eq!(
            error.to_string(),
            format!("Unexpected upload response. {SEND_LOCALLY_HINT}")
        );
    }

    #[tokio::test]
    async fn upload_rejects_a_success_page_that_is_not_the_reply() {
        let error = upload_against(200, "<html>Sign in to the network</html>".into())
            .await
            .expect_err("a captive portal page is not a reply");
        assert_eq!(
            error.to_string(),
            format!("Failed to parse upload response. {SEND_LOCALLY_HINT}")
        );
    }

    #[tokio::test]
    async fn response_read_is_capped() {
        use httptest::{Expectation, Server, matchers::request, responders::status_code};
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/"))
                .respond_with(status_code(200).body("x".repeat(MAX_RESPONSE_BYTES * 2 + 7))),
        );
        let mut response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(server.url("/").to_string())
            .send()
            .await
            .unwrap();
        let (body, read_error) = read_capped(&mut response).await;
        assert!(read_error.is_none());
        assert_eq!(body.len(), MAX_RESPONSE_BYTES);
    }

    #[test]
    fn upload_failure_shows_the_trust_summary_only_when_given() {
        let summary = OsTrustSummary {
            found: 3,
            added: 2,
            ..OsTrustSummary::default()
        };
        assert_eq!(
            upload_failure_message(Some(&summary)),
            format!(
                "Failed to upload report (2 of 3 OS trust store certificates added). \
                 {SEND_LOCALLY_HINT}"
            )
        );
        assert_eq!(
            upload_failure_message(None),
            format!("Failed to upload report. {SEND_LOCALLY_HINT}")
        );
    }

    /// A refused connection is a connect error (`is_connect()`), like a TLS
    /// rejection, but the trust summary would mislead there.
    #[tokio::test]
    async fn refused_connection_does_not_show_the_trust_summary() {
        // Bound but never listening: the port stays ours, and connecting to
        // it is refused, with no window for another socket to take it.
        let reserved = tokio::net::TcpSocket::new_v4().unwrap();
        reserved.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let port = reserved.local_addr().unwrap().port();
        let error = reqwest::Client::builder()
            .no_proxy()
            .timeout(StdDuration::from_secs(10))
            .build()
            .unwrap()
            .get(format!("http://127.0.0.1:{port}/"))
            .send()
            .await
            .expect_err("nothing listens on the reserved port");
        assert!(error.is_connect());
        let summary = OsTrustSummary {
            found: 3,
            added: 2,
            ..OsTrustSummary::default()
        };
        assert_eq!(
            upload_send_error(error, &summary).to_string(),
            upload_failure_message(None)
        );
    }

    #[test]
    fn report_codes_are_short_ascii_tokens() {
        assert_eq!(validated_report_code("Q69UF2").unwrap(), "Q69UF2");
        assert!(validated_report_code("ABCD").is_ok());
        assert!(validated_report_code(&"A".repeat(32)).is_ok());
        for bad in [
            "",
            "ABC",
            "\u{1b}]0;pwned\u{7}",
            "ABC DEF",
            "ABC\nDEF",
            "ÄBCDEF",
        ] {
            assert!(validated_report_code(bad).is_err(), "{bad:?} accepted");
        }
        assert!(validated_report_code(&"A".repeat(33)).is_err());
    }

    #[test]
    fn printable_error_body_keeps_terminal_control_out_and_marks_truncation() {
        assert_eq!(printable_error_body(""), "");
        // Each character that could drive or fake terminal output, including
        // both ends of every stripped range and the bidi isolates inside one.
        for c in [
            '\u{1b}',
            '\u{7f}',
            '\u{9b}',
            '\u{ad}',
            '\u{61c}',
            '\u{200b}',
            '\u{200f}',
            '\u{202a}',
            '\u{202b}',
            '\u{202e}',
            '\u{2060}',
            '\u{2066}',
            '\u{2069}',
            '\u{206f}',
            '\u{feff}',
            '\u{e0000}',
            '\u{e007f}',
        ] {
            assert_eq!(printable_error_body(&format!("a{c}b")), "ab", "{c:?} kept");
        }
        // Line breaks and tabs become spaces, so the body cannot fake lines,
        // and runs of them collapse so indentation does not use up the budget.
        for c in ['\n', '\r', '\t', '\u{2028}', '\u{2029}'] {
            assert_eq!(printable_error_body(&format!("a{c}b")), "a b", "{c:?}");
        }
        assert_eq!(printable_error_body("a \n\t  \r\n b"), "a b");
        // Leading and trailing whitespace (an error page's final newline) is
        // dropped rather than shown before the hint.
        assert_eq!(printable_error_body("\n  Forbidden\n"), "Forbidden");
        assert_eq!(
            printable_error_body("\u{1b} Forbidden \u{200b}"),
            "Forbidden"
        );
        let exactly = "x".repeat(MAX_ERROR_BODY_CHARS);
        assert_eq!(
            printable_error_body(&format!("{exactly} \u{200b}")),
            exactly,
            "only stripped characters followed: nothing was cut off"
        );
        // Ordinary text, including non-ASCII, passes through untouched.
        let text = "日本語 é\u{a0}x\u{ae}";
        assert_eq!(printable_error_body(text), text);
        let exactly = "é".repeat(MAX_ERROR_BODY_CHARS);
        assert_eq!(printable_error_body(&exactly), exactly);
        let over = "é".repeat(MAX_ERROR_BODY_CHARS + 1);
        assert_eq!(printable_error_body(&over), format!("{exactly}…"));
        // Stripped characters do not count toward the limit.
        let padded = format!("{}{exactly}", "\u{1b}".repeat(10));
        assert_eq!(printable_error_body(&padded), exactly);
    }

    #[test]
    fn test_format_bytes() {
        assert_eq!(format_bytes(0), "0 bytes");
        assert_eq!(format_bytes(500), "500 bytes");
        assert_eq!(format_bytes(1024), "1.0 KB");
        assert_eq!(format_bytes(1536), "1.5 KB");
        assert_eq!(format_bytes(1048576), "1.0 MB");
        assert_eq!(format_bytes(1572864), "1.5 MB");
    }

    #[test]
    fn test_system_info() {
        let info = SystemInfo {
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            hostname: "test".to_string(),
        };
        assert!(!info.os.is_empty());
        assert!(!info.arch.is_empty());
    }

    #[test]
    fn test_report_serialization() {
        let report = DiagnosticReport {
            client_timestamp: "2025-01-01T00:00:00Z".to_string(),
            system_info: SystemInfo {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                hostname: "test".to_string(),
            },
            version_info: VersionInfo {
                version: "0.1.0".to_string(),
                git_commit: "abc123".to_string(),
                git_dirty: false,
                build_timestamp: "2025-01-01".to_string(),
            },
            logs: LogContents {
                main_log: Some("test log".to_string()),
                error_log: None,
                main_log_size_bytes: 8,
                error_log_size_bytes: 0,
                main_log_original_size_bytes: 100,
                error_log_original_size_bytes: 0,
                wrapper_log: None,
                logs_error: None,
            },
            config: None,
            network_status: None,
            network_status_error: None,
            auto_update_status: None,
            user_message: Some("Test message".to_string()),
            home_rewritten: false,
        };

        let json = serde_json::to_string(&report).unwrap();
        assert!(json.contains("linux"));
        assert!(json.contains("test log"));
    }

    #[test]
    fn test_diagnostics_to_json_with_populated_contract_states() {
        // Regression for #3987: serde_json::to_string_pretty(&NodeDiagnosticsResponse)
        // panicked with "key must be a string" when contract_states had any entries,
        // because ContractKey derives Serialize as a struct (not a string) and
        // serde_json forbids non-string JSON object keys. Every report from a node
        // hosting at least one contract was silently uploaded with empty
        // network_status. The fix builds JSON manually with stringified keys.
        use freenet_stdlib::client_api::ContractState;
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        use std::collections::HashMap;

        let key1 = ContractKey::from_id_and_code(
            ContractInstanceId::new([1u8; 32]),
            CodeHash::new([2u8; 32]),
        );
        let key2 = ContractKey::from_id_and_code(
            ContractInstanceId::new([3u8; 32]),
            CodeHash::new([4u8; 32]),
        );
        let mut contract_states = HashMap::new();
        contract_states.insert(
            key1.to_string(),
            ContractState {
                subscribers: 2,
                subscriber_peer_ids: vec!["peer-a".to_string(), "peer-b".to_string()],
                size_bytes: 1234,
            },
        );
        contract_states.insert(
            key2.to_string(),
            ContractState {
                subscribers: 0,
                subscriber_peer_ids: vec![],
                size_bytes: 0,
            },
        );

        let diag = NodeDiagnosticsResponse {
            node_info: None,
            network_info: None,
            subscriptions: vec![],
            contract_states,
            system_metrics: None,
            connected_peers_detailed: vec![],
        };

        let json = diagnostics_to_json(&diag).expect("serialization must not fail");
        let parsed: serde_json::Value =
            serde_json::from_str(&json).expect("output must be valid JSON");

        // Field is preserved.
        let states = parsed["contract_states"]
            .as_object()
            .expect("contract_states must be a JSON object");
        assert_eq!(states.len(), 2);

        // Keys are the Base58 contract id (matches ContractKey's Display impl,
        // which is what the report viewer expects), not the struct form
        // {"instance":..., "code":...} that the broken derive produced.
        assert!(states.contains_key(&key1.to_string()));
        assert!(states.contains_key(&key2.to_string()));

        // Values round-trip.
        assert_eq!(states[&key1.to_string()]["subscribers"], 2);
        assert_eq!(states[&key1.to_string()]["size_bytes"], 1234);
    }

    #[test]
    fn test_native_serde_json_on_string_keyed_contract_states_succeeds() {
        // Regression guard for freenet/freenet-core#3993: since
        // freenet-stdlib 0.8.0 stringified `contract_states` keys
        // (freenet-stdlib#70), the pre-0.8 tripwire that asserted native
        // `serde_json::to_string` *fails* on a ContractKey-keyed map no
        // longer applies. Its inversion — native serialization must now
        // *succeed* and preserve the stringified key — is what lets
        // `diagnostics_to_json` be a thin `serde_json::to_string_pretty`
        // wrapper. If a future stdlib bump regresses the key type back to a
        // non-string, this test trips before the report path silently breaks.
        use freenet_stdlib::client_api::ContractState;
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        use std::collections::HashMap;

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([1u8; 32]),
            CodeHash::new([2u8; 32]),
        );
        let mut contract_states = HashMap::new();
        contract_states.insert(
            key.to_string(),
            ContractState {
                subscribers: 0,
                subscriber_peer_ids: vec![],
                size_bytes: 0,
            },
        );
        let diag = NodeDiagnosticsResponse {
            node_info: None,
            network_info: None,
            subscriptions: vec![],
            contract_states,
            system_metrics: None,
            connected_peers_detailed: vec![],
        };

        let json = serde_json::to_string(&diag)
            .expect("native serde_json must accept String-keyed contract_states");
        let parsed: serde_json::Value =
            serde_json::from_str(&json).expect("output must be valid JSON");
        assert!(
            parsed["contract_states"]
                .as_object()
                .expect("contract_states must be a JSON object")
                .contains_key(&key.to_string()),
            "stringified contract key must survive native serialization, got: {json}",
        );
    }

    #[test]
    fn test_diagnostics_to_json_with_empty_contract_states() {
        // The bug only triggered when contract_states had >=1 entry, but the
        // empty case is the path users with no hosted contracts hit. Asserting
        // both keeps either case from regressing.
        let diag = NodeDiagnosticsResponse {
            node_info: None,
            network_info: None,
            subscriptions: vec![],
            contract_states: std::collections::HashMap::new(),
            system_metrics: None,
            connected_peers_detailed: vec![],
        };

        let json = diagnostics_to_json(&diag).expect("serialization must not fail");
        let parsed: serde_json::Value =
            serde_json::from_str(&json).expect("output must be valid JSON");
        assert!(parsed["contract_states"].as_object().unwrap().is_empty());
    }

    #[test]
    fn test_diagnostics_to_json_all_fields_populated_round_trip() {
        // Guard against the derived serialization dropping or mangling a
        // field: every Option must be Some, every Vec must be non-empty, and
        // every top-level key must round-trip with a distinguishable value.
        // If a field is renamed, dropped, or gains a serde attribute that
        // changes the wire shape, the missing/renamed field surfaces here
        // instead of in production reports.
        use freenet_stdlib::client_api::{
            ConnectedPeerInfo, ContractState, NetworkInfo, NodeInfo, SubscriptionInfo,
            SystemMetrics,
        };
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        use std::collections::HashMap;

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([7u8; 32]),
            CodeHash::new([8u8; 32]),
        );
        let mut contract_states = HashMap::new();
        contract_states.insert(
            key.to_string(),
            ContractState {
                subscribers: 5,
                subscriber_peer_ids: vec!["peer-z".to_string()],
                size_bytes: 9999,
            },
        );

        let diag = NodeDiagnosticsResponse {
            node_info: Some(NodeInfo {
                peer_id: "peer-self".to_string(),
                is_gateway: true,
                location: Some("0.5".to_string()),
                listening_address: Some("0.0.0.0:31337".to_string()),
                uptime_seconds: 3600,
            }),
            network_info: Some(NetworkInfo {
                connected_peers: vec![("peer-x".to_string(), "10.0.0.1:31337".to_string())],
                active_connections: 1,
            }),
            subscriptions: vec![SubscriptionInfo {
                contract_key: ContractInstanceId::new([7u8; 32]),
                client_id: 42,
            }],
            contract_states,
            system_metrics: Some(SystemMetrics {
                active_connections: 1,
                hosting_contracts: 1,
            }),
            connected_peers_detailed: vec![ConnectedPeerInfo {
                peer_id: "peer-x".to_string(),
                address: "10.0.0.1:31337".to_string(),
            }],
        };

        let json = diagnostics_to_json(&diag).expect("serialization must not fail");
        let parsed: serde_json::Value =
            serde_json::from_str(&json).expect("output must be valid JSON");

        // All six top-level keys present and distinguishable.
        let obj = parsed.as_object().expect("top-level must be object");
        assert_eq!(obj.len(), 6, "expected six top-level fields, got {obj:?}");
        assert_eq!(parsed["node_info"]["peer_id"], "peer-self");
        assert_eq!(parsed["network_info"]["active_connections"], 1);
        assert_eq!(parsed["subscriptions"][0]["client_id"], 42);
        assert_eq!(parsed["system_metrics"]["hosting_contracts"], 1);
        assert_eq!(parsed["connected_peers_detailed"][0]["peer_id"], "peer-x");
        let states = parsed["contract_states"]
            .as_object()
            .expect("contract_states must be a JSON object");
        assert_eq!(states.len(), 1);
        assert_eq!(states[&key.to_string()]["size_bytes"], 9999);
    }

    #[test]
    fn test_extract_timestamp_plain() {
        // Plain timestamp without ANSI codes
        let line = "2025-12-26T17:28:28.636476Z INFO freenet: Starting";
        assert_eq!(
            extract_timestamp(line),
            Some("2025-12-26T17:28:28.636476Z".to_string())
        );
    }

    #[test]
    fn test_extract_timestamp_with_ansi() {
        // Timestamp surrounded by ANSI escape codes (as in actual logs)
        let line = "\x1b[2m2025-12-26T17:28:28.636476Z\x1b[0m \x1b[32m INFO\x1b[0m freenet";
        assert_eq!(
            extract_timestamp(line),
            Some("2025-12-26T17:28:28.636476Z".to_string())
        );
    }

    #[test]
    fn test_extract_timestamp_no_timestamp() {
        // Line without timestamp
        let line = "    at crates/core/src/bin/freenet.rs:136";
        assert_eq!(extract_timestamp(line), None);
    }

    #[test]
    fn test_extract_timestamp_adds_z_if_missing() {
        // Timestamp without trailing Z
        let line = "2025-12-26T17:28:28.636476 INFO";
        let result = extract_timestamp(line);
        assert!(result.is_some());
        assert!(result.unwrap().ends_with('Z'));
    }

    #[test]
    fn test_extract_timestamp_multibyte_char_across_scan_limit() {
        // Each line has a multi-byte character spanning byte 30, where the scan stops.
        let no_timestamp = format!("{}\u{65e5} refused", "x".repeat(29));
        let short_timestamp = "2025-12-26T17:28:28Z \u{e9}\u{65e5}\u{672c}\u{8a9e}";
        for (line, expected) in [
            (no_timestamp.as_str(), None),
            (short_timestamp, Some("2025-12-26T17:28:28Z".to_string())),
        ] {
            assert!(!line.is_char_boundary(30), "{line:?}");
            assert_eq!(extract_timestamp(line), expected, "{line:?}");
        }
    }

    #[test]
    fn test_read_log_file_keeps_localized_continuation_line() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("freenet.log");
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
        let localized = format!("{}\u{65e5}\u{672c}\u{8a9e}", "x".repeat(29));
        let log = format!("{now} ERROR freenet: failed\n{localized}");
        fs::write(&log_path, &log).unwrap();

        let (content, _) = read_log_file(&log_path, &mut LogProblems::default());

        assert_eq!(content, Some(log));
    }

    #[test]
    fn test_parse_ws_port_from_config() {
        // Test with ws-api-port
        let config = r#"
mode = "network"
[ws_api]
ws-api-port = 8080
"#;
        assert_eq!(parse_ws_port_from_config(config), Some(8080));

        // Test with underscore variant
        let config = "ws_api_port = 9000";
        assert_eq!(parse_ws_port_from_config(config), Some(9000));

        // Test with no port
        let config = "mode = \"network\"";
        assert_eq!(parse_ws_port_from_config(config), None);
    }

    #[test]
    fn test_find_log_files_patterns() {
        use std::fs;
        use tempfile::TempDir;

        let temp_dir = TempDir::new().unwrap();
        let log_dir = temp_dir.path().to_path_buf();

        // Create test files matching different log patterns
        fs::write(log_dir.join("freenet.log"), "legacy").unwrap();
        fs::write(log_dir.join("freenet.2025-12-26.log"), "daily").unwrap();
        fs::write(log_dir.join("freenet.2025-12-26-14.log"), "hourly").unwrap();
        fs::write(log_dir.join("freenet.error.log"), "error legacy").unwrap();
        fs::write(
            log_dir.join("freenet.error.2025-12-26-14.log"),
            "error hourly",
        )
        .unwrap();
        fs::write(log_dir.join("other.log"), "unrelated").unwrap();

        // Test finding main log files
        let main_files = find_log_files(&log_dir, "freenet", &mut LogProblems::default());
        let main_names: Vec<_> = main_files
            .iter()
            .filter_map(|p| p.file_name())
            .filter_map(|n| n.to_str())
            .collect();

        assert!(
            main_names.contains(&"freenet.log"),
            "Should find legacy format"
        );
        assert!(
            main_names.contains(&"freenet.2025-12-26.log"),
            "Should find daily format"
        );
        assert!(
            main_names.contains(&"freenet.2025-12-26-14.log"),
            "Should find hourly format"
        );
        assert!(
            !main_names.iter().any(|n| n.contains("error")),
            "Should not match error logs with 'freenet' prefix"
        );
        assert!(
            !main_names.contains(&"other.log"),
            "Should not match unrelated files"
        );

        // Test finding error log files
        let error_files = find_log_files(&log_dir, "freenet.error", &mut LogProblems::default());
        let error_names: Vec<_> = error_files
            .iter()
            .filter_map(|p| p.file_name())
            .filter_map(|n| n.to_str())
            .collect();

        assert!(
            error_names.contains(&"freenet.error.log"),
            "Should find error legacy format"
        );
        assert!(
            error_names.contains(&"freenet.error.2025-12-26-14.log"),
            "Should find error hourly format"
        );
    }

    #[test]
    fn test_read_log_file_no_timestamps_includes_all_content() {
        use tempfile::TempDir;

        let temp_dir = TempDir::new().unwrap();
        let log_path = temp_dir.path().join("freenet.error.log");

        // Simulate panic backtrace output (no timestamps)
        let panic_content = "\
thread 'main' panicked at 'called `Result::unwrap()` on an `Err` value: AddrInUse', src/main.rs:42
stack backtrace:
   0: std::panicking::begin_panic_handler
   1: core::panicking::panic_fmt
   2: core::result::unwrap_failed
   3: freenet::main";
        fs::write(&log_path, panic_content).unwrap();

        let (content, original_size) = read_log_file(&log_path, &mut LogProblems::default());

        assert!(
            content.is_some(),
            "Files with no timestamps should still be included"
        );
        let content = content.unwrap();
        assert!(
            content.contains("panicked"),
            "Panic message should be preserved"
        );
        assert!(
            content.contains("stack backtrace"),
            "Backtrace should be preserved"
        );
        assert_eq!(original_size, panic_content.len() as u64);
    }

    /// Short per-attempt timeout for tests that exercise the timeout path.
    /// 200ms is long enough to avoid CI flakes but short enough that a
    /// retry test can run multiple attempts in under a second.
    const TEST_TIMEOUT: StdDuration = StdDuration::from_millis(200);

    /// Regression for issue #3897: when no node is listening, the report must
    /// surface a concrete error instead of silently setting `network_status`
    /// to `None`. Uses a port that nothing is bound to so `connect_async`
    /// fails with connection-refused.
    #[tokio::test]
    async fn test_query_with_fallback_connection_refused_reports_error() {
        // Pick a port unlikely to have anything listening on loopback.
        // If this ever flakes, a real listener on that port is the only
        // explanation and the test is still telling us something useful.
        let port = 59111;

        let result = query_with_fallback(port, 0, TEST_TIMEOUT).await;

        let err = result.expect_err("no listener → must return Err, not silent None");
        assert!(
            err.contains("127.0.0.1") && err.contains("[::1]"),
            "error should mention BOTH loopback hosts, got: {err}"
        );
        assert!(
            err.contains(&port.to_string()),
            "error should include the port number, got: {err}"
        );
        // Must NOT be empty: the whole point is no silent failure.
        assert!(!err.is_empty());
    }

    /// Regression for issue #3897: when the connect step hangs forever, the
    /// query must time out and the error must identify timeout (not empty,
    /// not connection-refused wording). Uses a TCP listener that accepts
    /// the connection but never sends any WebSocket handshake bytes, so
    /// tokio-tungstenite's `connect_async` blocks on the handshake until
    /// our timeout fires.
    #[tokio::test]
    async fn test_query_with_fallback_timeout_reports_error() {
        use tokio::net::TcpListener;

        // Bind on IPv4 loopback only. The [::1] attempt will fail with
        // connection-refused immediately; we only need one of the two
        // attempts to hit the timeout path.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        // Accept the connection but never write any handshake bytes, so
        // `connect_async` blocks until the per-attempt timeout fires.
        // Holding `_handle` keeps the accept task alive.
        let _handle = tokio::spawn(async move {
            loop {
                let (_stream, _) = match listener.accept().await {
                    Ok(v) => v,
                    Err(_) => break,
                };
                // Keep the stream alive so the client's handshake hangs.
                std::mem::forget(_stream);
            }
        });

        let result = query_with_fallback(port, 0, TEST_TIMEOUT).await;

        let err = result.expect_err("handshake never completes → must return Err");
        assert!(
            err.contains("timed out") || err.contains("timeout"),
            "error should identify timeout, got: {err}"
        );
        assert!(
            err.contains(&port.to_string()),
            "error should include the port number, got: {err}"
        );
    }

    /// Regression for issue #3897: verify `retry_attempts > 0` actually
    /// causes a second attempt when the first times out. The production
    /// config passes `WS_RETRY_ATTEMPTS=1`, so this path must be exercised
    /// by the test suite.
    #[tokio::test]
    async fn test_query_with_fallback_retries_on_timeout() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_clone = accepts.clone();

        // Accept every connection and hang (never complete handshake).
        let _handle = tokio::spawn(async move {
            loop {
                let (_stream, _) = match listener.accept().await {
                    Ok(v) => v,
                    Err(_) => break,
                };
                accepts_clone.fetch_add(1, Ordering::SeqCst);
                std::mem::forget(_stream);
            }
        });

        // retry_attempts=1 → 2 attempts per host × 1 host that accepts = 2 timeouts.
        // ([::1] gets connection-refused immediately, not counted in accepts.)
        let result = query_with_fallback(port, 1, TEST_TIMEOUT).await;
        assert!(result.is_err());

        // Give the accept task a moment to register both connections.
        tokio::time::sleep(StdDuration::from_millis(50)).await;

        let total_accepts = accepts.load(Ordering::SeqCst);
        assert_eq!(
            total_accepts, 2,
            "retry_attempts=1 must produce 2 v4 accepts (initial + 1 retry); got {total_accepts}"
        );

        // Error string must mention both attempts so operators can see the
        // retry actually happened.
        let err = result.unwrap_err();
        assert!(
            err.contains("attempt 1/2") && err.contains("attempt 2/2"),
            "error should identify both attempts, got: {err}"
        );
    }

    /// Of several wrapper logs the newest (by modification
    /// time) is the one carried, cut to the size cap.
    #[test]
    fn the_report_carries_the_newest_wrapper_log() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        let now = std::time::SystemTime::now();
        let day = std::time::Duration::from_secs(24 * 3600);
        for (name, body, age) in [
            ("freenet-wrapper.2026-10-18.log", "old day\n", day * 2),
            (
                "freenet-wrapper.2026-10-19.log",
                "newest\n",
                std::time::Duration::ZERO,
            ),
            (
                "freenet-wrapper.2026-10-20.log",
                "stale despite its name\n",
                day,
            ),
        ] {
            fs::write(dir.join(name), body.repeat(100)).unwrap();
            fs::File::options()
                .write(true)
                .open(dir.join(name))
                .unwrap()
                .set_modified(now - age)
                .unwrap();
        }
        let tail = read_wrapper_log_tail(&dir, 64, &mut LogProblems::default()).unwrap();
        assert!(tail.len() <= 64, "{}", tail.len());
        assert!(tail.lines().all(|line| line == "newest"), "{tail}");
        // The report carries at most this much of it.
        assert_eq!(MAX_WRAPPER_LOG_SIZE, 64 * 1024);
    }

    /// The Windows wrapper writes `freenet update`'s
    /// output to `freenet-wrapper.YYYY-MM-DD.log`, which the node-log pattern
    /// never matched. The report carries the newest one's end, cut at a line.
    #[test]
    fn the_report_carries_the_end_of_the_wrapper_log() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        assert_eq!(
            read_wrapper_log_tail(&dir, 64, &mut LogProblems::default()),
            None
        );
        fs::write(dir.join("freenet.2026-10-15.log"), "node line\n").unwrap();
        assert_eq!(
            read_wrapper_log_tail(&dir, 64, &mut LogProblems::default()),
            None,
            "not a wrapper log"
        );
        let mut log = String::new();
        for i in 0..20 {
            log.push_str(&format!("12:00:{i:02}: line {i}\n"));
        }
        log.push_str("Freenet update to 0.2.141 failed: connection reset\n");
        fs::write(dir.join("freenet-wrapper.2026-10-15.log"), &log).unwrap();
        let tail = read_wrapper_log_tail(&dir, 80, &mut LogProblems::default()).unwrap();
        assert!(tail.ends_with("connection reset\n"), "{tail}");
        assert!(tail.len() <= 80);
        assert!(
            tail.starts_with("12:") || tail.starts_with("Freenet"),
            "starts at a line: {tail}"
        );
        let whole = read_wrapper_log_tail(&dir, 64 * 1024, &mut LogProblems::default()).unwrap();
        assert_eq!(whole, log);
        let report = ReportCommand {
            local: None,
            message: None,
            no_message: true,
            server: String::new(),
            yes: false,
        };
        let logs = report.collect_logs(Some(dir)).unwrap();
        assert!(logs.wrapper_log.unwrap().contains("connection reset"));
    }

    /// #5799: the report carries why auto-update is holding off, taken from
    /// the cooldown record for this binary's version, omitted when there is
    /// none, and printed in the summary.
    #[test]
    fn the_report_carries_the_auto_update_status() {
        // Gathered by collect_report from the record for this binary's
        // version, and put in the report. Bounded to that method, so a match
        // elsewhere in the file (this test's own text included) cannot count.
        let src = include_str!("report.rs").replace("\r\n", "\n");
        let collect = item_code(&src, "    fn collect_report(", "\n    }\n");
        assert!(
            collect.contains(
                "letauto_update_status=super::rollback::update_cooldown_summary(version);"
            ),
            "{collect}"
        );
        assert!(collect.contains(
            "network_status_error,auto_update_status,user_message,home_rewritten:false,};"
        ));
        // Printed in the summary: behaviour, not source.
        let mut report = sample_report();
        assert!(
            !summary_lines(&report)
                .iter()
                .any(|line| line.contains("Auto-update"))
        );
        report.auto_update_status = Some("Update to 0.2.141 failed 1 time(s)".into());
        assert_eq!(
            summary_lines(&report).last().map(String::as_str),
            Some("  - Auto-update: Update to 0.2.141 failed 1 time(s)")
        );
        report.auto_update_status = None;
        let src = include_str!("report.rs").replace("\r\n", "\n");
        let print = item_code(&src, "    fn print_summary(", "\n    }\n");
        assert!(
            print.contains("forlineinsummary_lines(report){eprintln!(\"{line}\");}"),
            "{print}"
        );
        assert!(
            !serde_json::to_string(&report)
                .unwrap()
                .contains("auto_update_status")
        );
        report.auto_update_status = Some("Update to 0.2.141 failed 1 time(s)".into());
        let json = serde_json::to_string(&report).unwrap();
        assert!(json.contains("\"auto_update_status\":\"Update to 0.2.141 failed"));
    }

    /// Every config value that can identify the user or unlock their node:
    /// (key as written, value). Both spellings of a key are covered where a
    /// release has written both, since the allowlist matches either.
    const SENSITIVE_CONFIG: &[(&str, &str)] = &[
        (
            "transport_keypair",
            "\"/home/alice/.local/share/freenet/secrets/transport_keypair\"",
        ),
        ("transport-keypair", "\"/home/alice/keypair-2\""),
        (
            "nonce",
            "\"/home/alice/.local/share/freenet/secrets/nonce\"",
        ),
        (
            "cipher",
            "\"/home/alice/.local/share/freenet/secrets/cipher\"",
        ),
        ("contracts_dir", "\"/home/alice/contracts\""),
        ("delegates_dir", "\"/home/alice/delegates\""),
        ("secrets_dir", "\"/home/alice/secrets\""),
        ("db_dir", "\"/home/alice/db\""),
        ("event_log", "\"/home/alice/event_log\""),
        ("data_dir", "\"/home/alice/data\""),
        ("config_dir", "\"/home/alice/config\""),
        ("log_dir", "\"/home/alice/logs\""),
        ("wasmtime_cache_dir", "\"/home/alice/wasmtime\""),
        ("network-address", "\"203.0.113.7\""),
        ("network-port", "31999"),
        ("public_network_address", "\"198.51.100.23\""),
        ("public-network-address", "\"198.51.100.24\""),
        ("public_port", "31998"),
        ("public-network-port", "31997"),
        ("ws-api-address", "\"192.168.1.44\""),
        ("blocked_addresses", "[\"192.0.2.1:1234\"]"),
        ("allowed-host", "[\"alice-box.example\"]"),
        ("allowed-source-cidrs", "[\"10.9.0.0/16\"]"),
        ("custom-domain-targets", "[\"alice.example\"]"),
        (
            "identity-handoff-source",
            "\"https://handoff.alice.example\"",
        ),
        (
            "identity-handoff-origins",
            "[\"https://origin.alice.example\"]",
        ),
        (
            "telemetry-endpoint",
            "\"https://user:pass@telemetry.alice.example\"",
        ),
        (
            "otel-endpoint",
            "\"https://otel.alice.example/v1?token=abc\"",
        ),
        ("location", "0.123456"),
        ("id", "\"alice-node\""),
        ("gateways", "[\"203.0.113.9:31337\"]"),
    ];

    fn parse(toml_text: &str) -> toml::Table {
        toml_text.parse().expect("redacted config is TOML")
    }

    #[test]
    fn redaction_replaces_every_sensitive_value_and_keeps_its_key() {
        let raw: String = SENSITIVE_CONFIG
            .iter()
            .map(|(k, v)| format!("{k} = {v}\n"))
            .collect();
        let redacted = redact_config(&raw);
        let table = parse(&redacted);
        for (key, value) in SENSITIVE_CONFIG {
            assert_eq!(
                table.get(*key).and_then(|v| v.as_str()),
                Some(REDACTED),
                "{key} must be kept and redacted:\n{redacted}"
            );
            let bare = value.trim_matches(|c| c == '"' || c == '[' || c == ']');
            assert!(
                !redacted.contains(bare),
                "{key}'s value {bare} leaked:\n{redacted}"
            );
        }
        for leak in ["alice", "203.0.113", "198.51.100", "192.168", "token=abc"] {
            assert!(!redacted.contains(leak), "{leak} leaked:\n{redacted}");
        }
    }

    #[test]
    fn redaction_keeps_safe_values() {
        let raw = "mode = \"network\"\nlog_level = \"info\"\nis_gateway = false\n\
                   max_blocking_threads = 32\nmax-hosting-disk = 5368709120\n\
                   ws-api-port = 7509\ncongestion-control = \"bbr\"\n\
                   min-number-of-connections = 10\ntelemetry-enabled = true\n\
                   skip_load_from_network = false\notel-auth-mode = \"none\"\n";
        let table = parse(&redact_config(raw));
        assert_eq!(table, parse(raw));
        assert!(!redact_config(raw).contains(REDACTED));
    }

    /// Every allowlisted key survives, in either spelling.
    #[test]
    fn every_allowlisted_key_is_kept_in_both_spellings() {
        for key in SAFE_CONFIG_KEYS {
            for spelling in [key.to_string(), key.replace('-', "_")] {
                let raw = format!("{spelling} = 42\n");
                assert_eq!(
                    parse(&redact_config(&raw)).get(&spelling),
                    Some(&toml::Value::Integer(42)),
                    "{spelling}"
                );
            }
        }
    }

    /// The allowlist's point: a key nobody has classified is redacted.
    #[test]
    fn an_unknown_future_key_is_redacted() {
        let raw = "future-api-secret = \"s3cr3t\"\nfuture_limit = 5\n\
                   [future-section]\nmode = \"hunter2\"\napi_key = \"k3y\"\n";
        let redacted = redact_config(raw);
        let table = parse(&redacted);
        assert_eq!(table["future-api-secret"].as_str(), Some(REDACTED));
        assert_eq!(table["future_limit"].as_str(), Some(REDACTED));
        // A nested table keeps its keys, but even an allowlisted name inside
        // it is redacted: only top-level keys are judged.
        assert_eq!(table["future-section"]["mode"].as_str(), Some(REDACTED));
        assert_eq!(table["future-section"]["api_key"].as_str(), Some(REDACTED));
        for leak in ["s3cr3t", "hunter2", "k3y"] {
            assert!(!redacted.contains(leak), "{leak} leaked:\n{redacted}");
        }
    }

    #[test]
    fn local_bind_addresses_are_kept_and_others_redacted() {
        for kept in ["127.0.0.1", "0.0.0.0", "::", "::1"] {
            let raw = format!("network-address = \"{kept}\"\nws-api-address = \"{kept}\"\n");
            assert_eq!(parse(&redact_config(&raw)), parse(&raw), "{kept}");
        }
        for redacted in ["192.168.1.5", "203.0.113.7", "fe80::1", "not-an-ip"] {
            let raw =
                format!("network-address = \"{redacted}\"\nws-api-address = \"{redacted}\"\n");
            let out = redact_config(&raw);
            assert!(!out.contains(redacted), "{out}");
            assert_eq!(parse(&out)["ws-api-address"].as_str(), Some(REDACTED));
        }
    }

    /// A file that is not TOML cannot be redacted key by key, so none of it
    /// is sent. Comments never survive either.
    #[test]
    fn an_unparseable_config_is_left_out_and_comments_are_dropped() {
        let out = redact_config("transport_keypair = \"/home/alice/key\"\nthis is not toml");
        assert!(!out.contains("alice"), "{out}");
        assert!(out.starts_with('#'), "{out}");
        let out = redact_config("# alice's node, password hunter2\nmode = \"network\"\n");
        assert!(!out.contains("hunter2") && !out.contains("alice"), "{out}");
    }

    /// `collect_report` reads the config once, and the report it returns has
    /// been through `sanitize_report`. Bounded to `collect_report`; what
    /// `sanitize_report` does to the payload is
    /// `the_uploaded_payload_carries_no_secret_or_home_path`.
    #[test]
    fn the_report_is_sanitized_before_collect_report_returns_it() {
        let src = include_str!("report.rs").replace("\r\n", "\n");
        let collect = item_code(&src, "    fn collect_report(", "\n    }\n");
        assert_eq!(collect.matches("collect_config(").count(), 1, "{collect}");
        assert!(collect.contains("config:raw_config,"), "{collect}");
        assert!(
            collect.ends_with(
                "sanitize_report(&mutreport,&home_spellings(),&login_names());Ok(report)"
            ),
            "{collect}"
        );
        assert_eq!(collect.matches("Ok(").count(), 2, "{collect}");
    }

    /// The sentinel secrets a sample report is seeded with, as a node would
    /// write them: config values, this user's home directory (deliberately
    /// outside `/home`, so only the home rewrite can remove it) and other
    /// accounts' homes (only the generic user-segment rewrite can).
    const HOME: &str = "/srv/sentinel-home";

    fn report_with_secrets() -> DiagnosticReport {
        let mut report = sample_report();
        report.config = Some(
            "mode = \"network\"\n\
             transport_keypair = \"/srv/sentinel-home/.local/share/freenet/keypair\"\n\
             public_network_address = \"198.51.100.77\"\n\
             public_port = 31777\n\
             otel-endpoint = \"https://otel.example/?token=SENTINEL-TOKEN\"\n\
             future-secret = \"SENTINEL-FUTURE\"\n"
                .to_string(),
        );
        report.logs.main_log = Some(
            "2026-12-10T00:00:00Z INFO Loading contract store \
             db_path=/srv/sentinel-home/.local/share/freenet/db\n"
                .to_string(),
        );
        report.logs.main_log_size_bytes = 999;
        report.logs.error_log =
            Some("WARN cache at /home/other-account/.cache/freenet failed\n".to_string());
        report.logs.wrapper_log = Some("update to /srv/sentinel-home/bin failed".to_string());
        report.network_status = Some(r#"{"data_dir":"/srv/sentinel-home/data"}"#.to_string());
        report.network_status_error =
            Some(r"failed to read C:\Users\WinSentinel\AppData\freenet".to_string());
        report.auto_update_status =
            Some("failed: /Users/macsentinel/.local/bin/freenet busy".to_string());
        report
    }

    /// Takes one request, returns its body through the channel, and answers
    /// with a valid report code.
    async fn capturing_server() -> (String, tokio::sync::oneshot::Receiver<Vec<u8>>) {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/api/reports", listener.local_addr().unwrap());
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = tokio::io::BufReader::new(stream);
            let mut length = 0;
            loop {
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            stream.read_exact(&mut body).await.unwrap();
            let reply = "{\"code\":\"ABC123\"}";
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{reply}",
                reply.len()
            );
            stream
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
            tx.send(body).unwrap();
        });
        (url, rx)
    }

    /// What actually leaves the machine: the report is sanitized as
    /// `collect_report` does, uploaded through the real upload path, and the
    /// gzipped body the server receives is searched for every sentinel.
    #[tokio::test]
    async fn the_uploaded_payload_carries_no_secret_or_home_path() {
        use std::io::Read;
        let mut report = report_with_secrets();
        sanitize_report(&mut report, &[HOME.to_string()], &[]);
        let (url, body) = capturing_server().await;
        let command = ReportCommand {
            local: None,
            message: None,
            no_message: true,
            server: url,
            yes: true,
        };
        command
            .upload_report_with(&report, reqwest::Client::builder().no_proxy())
            .await
            .unwrap();
        let mut json = String::new();
        flate2::read::GzDecoder::new(&body.await.unwrap()[..])
            .read_to_string(&mut json)
            .unwrap();
        for sentinel in [
            "sentinel-home",
            "other-account",
            "WinSentinel",
            "macsentinel",
            "198.51.100.77",
            "31777",
            "SENTINEL-TOKEN",
            "SENTINEL-FUTURE",
        ] {
            assert!(!json.contains(sentinel), "{sentinel} uploaded:\n{json}");
        }
        // Still useful: keys kept, safe values kept, paths kept under ~.
        let uploaded: DiagnosticReport = serde_json::from_str(&json).unwrap();
        let config = uploaded.config.unwrap();
        for kept in ["mode = \"network\"", "transport_keypair", "future-secret"] {
            assert!(config.contains(kept), "{kept} missing:\n{config}");
        }
        let main_log = uploaded.logs.main_log.unwrap();
        assert!(
            main_log.contains("db_path=~/.local/share/freenet/db"),
            "{main_log}"
        );
        assert_eq!(uploaded.logs.main_log_size_bytes, main_log.len() as u64);
        let error_log = uploaded.logs.error_log.unwrap();
        assert!(error_log.contains("/home/<user>/.cache"), "{error_log}");
        assert_eq!(uploaded.network_status.unwrap(), r#"{"data_dir":"~/data"}"#);
        assert_eq!(
            uploaded.network_status_error.unwrap(),
            r"failed to read C:\Users\<user>\AppData\freenet"
        );
    }

    /// [`scrub_paths_with`] with this user's names taken from `homes`.
    fn scrub_paths(text: &str, homes: &[String]) -> String {
        scrub_paths_with(text, homes, &own_names(homes, &[]))
    }

    fn homes(home: &str) -> Vec<String> {
        vec![home.to_string()]
    }

    #[test]
    fn the_home_directory_is_rewritten_in_every_spelling() {
        assert_eq!(
            scrub_paths(
                "db=/srv/al/db cache=/srv/al/ end /srv/al",
                &homes("/srv/al/")
            ),
            "db=~/db cache=~/ end ~"
        );
        let windows = r"C:\Users\Al";
        assert_eq!(
            scrub_paths(
                r#"a=C:\Users\Al\db b="C:\\Users\\Al\\x" c=C:/Users/Al/y d=c:\users\AL\z"#,
                &homes(windows)
            ),
            r#"a=~\db b="~\\x" c=~/y d=~\z"#
        );
        // Every spelling given is rewritten (home_spellings adds the
        // canonical one, e.g. a symlinked home).
        assert_eq!(
            scrub_paths(
                "a=/u/al/x b=/data/al/y",
                &["/u/al".to_string(), "/data/al".to_string()]
            ),
            "a=~/x b=~/y"
        );
        // A home at or near the root would rewrite every path.
        for root in ["/", "", "C:", r"C:\", "C:/"] {
            assert_eq!(usable_home(root), None, "{root:?}");
            assert_eq!(
                scrub_paths("/var/log/x C:x", &homes(root)),
                "/var/log/x C:x"
            );
        }
        // No home: the config is still redacted, and the summary does not
        // promise a ~ rewrite.
        let mut report = report_with_secrets();
        sanitize_report(&mut report, &[], &[]);
        assert!(!report.config.unwrap().contains("198.51.100.77"));
        assert!(!report.home_rewritten);
    }

    /// The home is replaced only where it ends at a path boundary, so a
    /// longer name sharing its prefix keeps its own path.
    #[test]
    fn the_home_rewrite_stops_at_a_path_boundary() {
        assert_eq!(
            scrub_paths("/rootfs/x /root/y \"/root\" /root", &homes("/root")),
            "/rootfs/x ~/y \"~\" ~"
        );
        assert_eq!(
            scrub_paths("/srv/alice/x /srv/al/y", &homes("/srv/al")),
            "/srv/alice/x ~/y"
        );
    }

    /// Any account's name under a user directory ([`USER_DIRS`]) is removed, also
    /// when the node runs as someone other than the user sending the report,
    /// and whatever home this process thinks it has.
    #[test]
    fn other_accounts_user_names_are_removed() {
        let text = r#"/home/bob/x /Users/Bob/x C:\Users\bob\x "C:\\Users\\bob\\x" c:\users\BOB~1\x /var/home/eve/y /home/"#;
        assert_eq!(
            scrub_paths(text, &homes("/srv/someone-else")),
            r#"/home/<user>/x /Users/<user>/x C:\Users\<user>\x "C:\\Users\\<user>\\x" c:\users\<user>\x /var/home/<user>/y /home/"#
        );
        // Idempotent, and paths without a user directory are untouched.
        let once = scrub_paths(text, &[]);
        assert_eq!(scrub_paths(&once, &[]), once);
        assert_eq!(
            scrub_paths("/var/lib/freenet/db", &[]),
            "/var/lib/freenet/db"
        );
    }

    /// Profile directories that belong to no one keep their names, and a
    /// `/users/` that does not start an absolute path (a URL, a deeper
    /// directory) is not a home directory.
    #[test]
    fn shared_profiles_and_non_home_users_paths_are_kept() {
        let kept = r"C:\Users\Public\x C:\Users\Default\x C:\Users\All Users\x /Users/Shared/x c:\users\default user\x https://example.com/users/bob /data/users/bob";
        assert_eq!(scrub_paths(kept, &[]), kept);
        assert_eq!(
            scrub_paths("(/Users/bob/x) '/Users/bob' x=/Users/bob", &[]),
            "(/Users/<user>/x) '/Users/<user>' x=/Users/<user>"
        );
    }

    /// The home must start a path as well as end one, and the longest
    /// spelling is tried first.
    #[test]
    fn the_home_rewrite_needs_a_leading_boundary_and_prefers_the_longest_spelling() {
        assert_eq!(
            scrub_paths("/var/root/x /root/y", &homes("/root")),
            "/var/root/x ~/y"
        );
        assert_eq!(
            scrub_paths(
                "db=/srv/al/data/db",
                &["/srv/al".to_string(), "/srv/al/data".to_string()]
            ),
            "db=~/db"
        );
    }

    /// Sentence punctuation after a path ends it, a dot inside a name does
    /// not, and a Windows name is found at any escaping depth.
    #[test]
    fn trailing_punctuation_and_deep_escaping() {
        assert_eq!(
            scrub_paths(
                "saved in /srv/al. Done, /srv/al! /srv/al.bak",
                &homes("/srv/al")
            ),
            "saved in ~. Done, ~! /srv/al.bak"
        );
        assert_eq!(
            scrub_paths("in /home/bob. Also /home/bob?, /home/j.smith/x", &[]),
            "in /home/<user>. Also /home/<user>?, /home/<user>/x"
        );
        assert_eq!(
            scrub_paths(
                r#""C:\\\\Users\\\\bob\\\\x" "C:\\\\\\\\Users\\\\\\\\eve""#,
                &[]
            ),
            r#""C:\\\\Users\\\\<user>\\\\x" "C:\\\\\\\\Users\\\\\\\\<user>""#
        );
    }

    /// A macOS or Windows profile name with a space is removed whole:
    /// unquoted, in a quoted path, JSON-escaped, and at the end of a line.
    #[test]
    fn a_profile_name_with_a_space_is_removed_whole() {
        let text = concat!(
            r"read C:\Users\John Smith\AppData\freenet",
            "\n",
            r#"path="C:\Users\John Smith\AppData" json={"dir":"C:\\Users\\John Smith\\x"}"#,
            "\n",
            "mac '/Users/Jane Doe/Library' (/Users/Jane Doe) dir /Users/Jane Doe.\n",
            r"end C:\Users\John Smith",
        );
        let out = scrub_paths(text, &homes("/srv/someone-else"));
        for surname in ["Smith", "Doe", "John", "Jane"] {
            assert!(!out.contains(surname), "{surname} left in:\n{out}");
        }
        assert_eq!(
            out,
            concat!(
                r"read C:\Users\<user>\AppData\freenet",
                "\n",
                r#"path="C:\Users\<user>\AppData" json={"dir":"C:\\Users\\<user>\\x"}"#,
                "\n",
                "mac '/Users/<user>/Library' (/Users/<user>) dir /Users/<user>.\n",
                r"end C:\Users\<user>",
            )
        );
        // A name with an apostrophe, outside quotes, stays whole too.
        assert_eq!(
            scrub_paths(r"C:\Users\Pat O'Brien\x", &[]),
            r"C:\Users\<user>\x"
        );
    }

    /// The user's own home with a space in it becomes ~ in the same places.
    #[test]
    fn an_own_home_with_a_space_becomes_tilde() {
        let windows = r"C:\Users\John Smith";
        assert_eq!(
            scrub_paths(
                r#"read C:\Users\John Smith\AppData path="C:\Users\John Smith\x" json="C:\\Users\\John Smith\\y" end C:\Users\John Smith"#,
                &homes(windows)
            ),
            r#"read ~\AppData path="~\x" json="~\\y" end ~"#
        );
        assert_eq!(
            scrub_paths(
                "a=/Users/Jane Doe/Library '/Users/Jane Doe'",
                &homes("/Users/Jane Doe")
            ),
            "a=~/Library '~'"
        );
    }

    /// An own home directly under `Users` is not a prefix of another
    /// account's longer profile name: that one is left to the generic
    /// scrub, so neither name is sent.
    #[test]
    fn an_own_profile_home_does_not_match_a_longer_profile_name() {
        let home = homes(r"C:\Users\John");
        assert_eq!(
            scrub_paths(r"a C:\Users\John Smith\x", &home),
            r"a C:\Users\<user>\x"
        );
        assert_eq!(scrub_paths(r"a C:\Users\John\x", &home), r"a ~\x");
        assert_eq!(scrub_paths(r#"a "C:\Users\John""#, &home), r#"a "~""#);
        assert_eq!(
            scrub_paths(r"(C:\Users\John) C:\Users\John", &home),
            r"(~) ~"
        );
        assert_eq!(
            scrub_paths(r#""C:\\Users\\John Smith\\x" "C:\\Users\\John\\y""#, &home),
            r#""C:\\Users\\<user>\\x" "~\\y""#
        );
        let mac = homes("/Users/john");
        assert_eq!(
            scrub_paths("a /Users/john smith/x b /Users/john/y '/Users/john'", &mac),
            "a /Users/<user>/x b ~/y '~'"
        );
        assert!(is_profile_home(r"C:\Users\John"));
        assert!(is_profile_home("/Users/john"));
        assert!(!is_profile_home("/home/al"));
        assert!(!is_profile_home("/srv/users-x/al"));
    }

    /// A profile whose name only starts with a shared profile's name is a
    /// user's, and is removed; the shared profiles themselves are kept.
    #[test]
    fn a_name_starting_with_a_shared_profile_name_is_removed() {
        assert_eq!(
            scrub_paths(
                r"a C:\Users\Public Jones\AppData b /Users/Shared Smith/Library",
                &[]
            ),
            r"a C:\Users\<user>\AppData b /Users/<user>/Library"
        );
        let kept =
            "a C:\\Users\\Public\\x b /Users/Shared/y\nd '/Users/Shared' c C:\\Users\\Public.";
        assert_eq!(scrub_paths(kept, &[]), kept);
    }

    /// Under `/home/` a shared profile's name is an ordinary account name.
    /// Since #6811 the exemption is per system: `Public` under macOS
    /// `/Users` and `Shared` under `C:\Users` are accounts too.
    #[test]
    fn shared_profile_names_are_scrubbed_under_home() {
        assert_eq!(
            scrub_paths("a /home/public/x b /home/shared/y c /home/default", &[]),
            "a /home/<user>/x b /home/<user>/y c /home/<user>"
        );
        let kept = "a /Users/Shared/x b C:\\Users\\Public\\y c C:\\\\Users\\\\Default\\\\z";
        assert_eq!(scrub_paths(kept, &[]), kept);
        assert_eq!(
            scrub_paths("a /Users/Public/x c C:\\\\Users\\\\Shared\\\\z", &[]),
            "a /Users/<user>/x c C:\\\\Users\\\\<user>\\\\z"
        );
    }

    /// #6811: user names in path forms the first scrub missed. Each row is
    /// (input, expected); no home is passed, so only the generic rules act.
    #[test]
    fn user_names_in_every_known_path_form_are_removed() {
        let cases: &[(&str, &str)] = &[
            // `/Users/` behind another path root.
            ("a /mnt/c/Users/bob/x", "a /mnt/c/Users/<user>/x"),
            ("a /mnt/D/users/Bob Smith/x", "a /mnt/D/users/<user>/x"),
            ("a file:///Users/bob/x", "a file:///Users/<user>/x"),
            ("a FILE:///users/bob", "a FILE:///users/<user>"),
            ("a file:///C:/Users/bob/x", "a file:///C:/Users/<user>/x"),
            (
                "a /System/Volumes/Data/Users/bob/x",
                "a /System/Volumes/Data/Users/<user>/x",
            ),
            (
                "a /Volumes/Macintosh HD/Users/bob/x",
                "a /Volumes/Macintosh HD/Users/<user>/x",
            ),
            (r"a C:/Users/bob/x", r"a C:/Users/<user>/x"),
            // Removable media.
            ("a /media/bob/usb/x", "a /media/<user>/usb/x"),
            ("a /run/media/bob/usb/x", "a /run/media/<user>/usb/x"),
            ("a '/media/bob'", "a '/media/<user>'"),
            // Pre-Vista profiles, and their 8.3 short name.
            (
                r"a C:\Documents and Settings\Bob Smith\x",
                r"a C:\Documents and Settings\<user>\x",
            ),
            (
                r#"a "C:\\Documents and Settings\\bob\\x""#,
                r#"a "C:\\Documents and Settings\\<user>\\x""#,
            ),
            (r"a C:\DOCUME~1\bob\x", r"a C:\DOCUME~1\<user>\x"),
            // 8.3 short profile names under Users.
            (r"a C:\Users\BOBSMI~1\x", r"a C:\Users\<user>\x"),
            // JSON with escaped slashes.
            (r#"{"d":"\/home\/bob\/x"}"#, r#"{"d":"\/home\/<user>\/x"}"#),
            (
                r#"{"d":"\/Users\/bob\/x"}"#,
                r#"{"d":"\/Users\/<user>\/x"}"#,
            ),
            (
                r#"{"d":"\/media\/bob\/x"}"#,
                r#"{"d":"\/media\/<user>\/x"}"#,
            ),
            // Percent-encoded.
            (
                "a file://%2Fhome%2Fbob%2Fx",
                "a file://%2Fhome%2F<user>%2Fx",
            ),
            (
                "a ?p=%2FUsers%2FBob%20Smith%2Fx",
                "a ?p=%2FUsers%2F<user>%2Fx",
            ),
            (
                "a ?p=C%3A%5CUsers%5Cbob%5Cx",
                "a ?p=C%3A%5CUsers%5C<user>%5Cx",
            ),
            ("a ?p=%2fhome%2fbob&q=1", "a ?p=%2fhome%2f<user>&q=1"),
            ("a file:///Users/Bob%20Smith/x", "a file:///Users/<user>/x"),
            // Another account's home spelled with a tilde.
            ("a ~bob/x '~bob/y'", "a ~<user>/x '~<user>/y'"),
            ("a ~jöhn/x", "a ~<user>/x"),
            // MSYS, Cygwin and WSL UNC spellings.
            ("a /c/Users/bob/x", "a /c/Users/<user>/x"),
            ("a /cygdrive/c/Users/bob/x", "a /cygdrive/c/Users/<user>/x"),
            (
                r"a \\wsl.localhost\Ubuntu\home\bob\x",
                r"a \\wsl.localhost\Ubuntu\home\<user>\x",
            ),
            (
                r#"{"d":"C:\/Documents and Settings\/bob\/x"}"#,
                r#"{"d":"C:\/Documents and Settings\/<user>\/x"}"#,
            ),
            // At the very end of the text.
            ("a /media/bob", "a /media/<user>"),
            ("a %2Fhome%2Fbob", "a %2Fhome%2F<user>"),
            // Case variants.
            (
                "a /HOME/bob/x /USERS/bob/y",
                "a /HOME/<user>/x /USERS/<user>/y",
            ),
        ];
        for (input, expected) in cases {
            assert_eq!(&scrub_paths(input, &[]), expected, "input: {input}");
            assert_eq!(
                &scrub_paths(expected, &[]),
                expected,
                "not idempotent: {input}"
            );
        }
    }

    /// The new rules leave paths and text that carry no user name alone.
    #[test]
    fn paths_without_a_user_name_are_kept() {
        let kept = [
            "https://example.com/users/bob",
            "https://example.com/media/bob.png",
            "/data/users/bob",
            "/srv/media/bob",
            "took ~5/10 s, ~/x stays",
            "BOBSMI~1 alone",
            "x%2Fhomeless a%2Fhome%2F&q=1 a %2Fhome%2F",
            "a /media/ b /home/",
            "https://h.example/api/run/media/x.png",
            "https://h.example/a/volumes/v/Users/bob",
            r"C:\proj\home\src\x",
            "C:\\Program Files\\x",
        ];
        for text in kept {
            assert_eq!(scrub_paths(text, &[]), text);
        }
    }

    /// Shared profiles are exempt only where the operating system owns that
    /// name: Public, Default, Default User and All Users under `C:\Users`,
    /// Shared under macOS `/Users`. Elsewhere the same name can be a real
    /// account, so it is removed.
    #[test]
    fn shared_profile_names_are_kept_only_where_the_system_owns_them() {
        let kept = r"C:\Users\Public\x C:/Users/Default/x c:\users\All Users\x /Users/Shared/x C:\Documents and Settings\All Users\x";
        assert_eq!(scrub_paths(kept, &[]), kept);
        assert_eq!(
            scrub_paths(
                r"a /Users/Public/x b /Users/default/y c C:\Users\Shared\z",
                &[]
            ),
            r"a /Users/<user>/x b /Users/<user>/y c C:\Users\<user>\z"
        );
    }

    /// This user's own name is removed where it appears outside a path, as
    /// a whole word, case-insensitively. Generic names are left alone, so a
    /// service account called `freenet` does not blank every log line.
    #[test]
    fn this_users_name_is_removed_outside_paths() {
        assert_eq!(
            scrub_paths(
                "alice running as alice, user=Alice CORP\\alice alicex xalice alice",
                &homes("/home/alice")
            ),
            "<user> running as <user>, user=<user> CORP\\<user> alicex xalice <user>"
        );
        // Part of a longer identifier or a key: not the name on its own.
        let kept = "alice_1 alice-laptop max-connections max=10 freenet-max crate::max max::Config";
        assert_eq!(scrub_paths(kept, &homes("/home/max")), kept);
        assert_eq!(scrub_paths("a max b", &homes("/home/max")), "a <user> b");
        assert_eq!(
            scrub_paths("user:max max:x:1000:1000", &homes("/home/max")),
            "user:<user> <user>:x:1000:1000"
        );
        // Login names go through the same filters as home-derived ones.
        assert_eq!(
            own_names(&[], &["root".into(), "ab".into(), "Bob".into()]),
            vec!["bob".to_string()]
        );
        assert_eq!(
            scrub_paths(r"owner JSmith ok", &homes(r"C:\Users\JSmith")),
            "owner <user> ok"
        );
        for generic in ["/var/lib/freenet", "/root", "/home/ubuntu", "/home/ab"] {
            let text = "freenet root ubuntu ab";
            assert_eq!(scrub_paths(text, &homes(generic)), text, "{generic}");
        }
        // A home that is not under a user directory names no one.
        for home in ["/tmp", "/var/empty", "/srv/config"] {
            let text = "queue empty, tmp and config";
            assert_eq!(scrub_paths(text, &homes(home)), text, "{home}");
        }
    }

    /// The login name counts even when the profile folder differs from it
    /// (`bob.CORP`, a Microsoft account's `bobsm`), and the redacted config
    /// is left alone by the own-name pass, whose only effect there would be
    /// on keys.
    #[test]
    fn the_login_name_is_removed_and_the_config_keys_are_kept() {
        let mut report = sample_report();
        report.logs.main_log = Some("started by bob from C:\\Users\\bob.CORP\\x".into());
        report.config = Some("max-number-of-connections = 200\n".into());
        sanitize_report(
            &mut report,
            &[r"C:\Users\bob.CORP".to_string()],
            &["bob".to_string(), "max".to_string()],
        );
        assert_eq!(
            report.logs.main_log.as_deref(),
            Some("started by <user> from ~\\x")
        );
        assert_eq!(
            report.config.as_deref(),
            Some("max-number-of-connections = 200\n")
        );
    }

    /// The scrub stays linear on a large log full of matches it must look
    /// at and reject (URL `/media/` segments) or rewrite. Before the
    /// lookbehind was bounded this ran for minutes; a hang fails it.
    #[test]
    fn scrubbing_a_large_log_full_of_near_misses_stays_fast() {
        let line = "GET https://h.example/web/k/media/x.png %2Fhome%2Fbob /Users/bob/y\n";
        let text = line.repeat(60_000);
        let out = scrub_paths(&text, &[]);
        assert_eq!(out.lines().count(), 60_000);
        assert!(!out.contains("bob"));
        assert!(out.contains("/media/x.png"));
    }

    /// A `/home` home still ends at sentence punctuation and spaces.
    #[test]
    fn a_home_under_home_still_ends_at_sentence_punctuation() {
        assert_eq!(
            scrub_paths(
                "saved to /home/al. Then /home/al! and /home/al, done /home/al",
                &homes("/home/al")
            ),
            "saved to ~. Then ~! and ~, done ~"
        );
    }

    /// `--local` leaves the file owner-only, also when it already existed
    /// with wider permissions.
    #[cfg(unix)]
    #[test]
    fn a_local_report_is_owner_only_even_over_an_existing_file() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("report.json");
        fs::write(&path, "old").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        let command = ReportCommand {
            local: Some(path.clone()),
            message: None,
            no_message: true,
            server: String::new(),
            yes: false,
        };
        command.save_local(&sample_report(), &path).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(
            fs::read_to_string(&path)
                .unwrap()
                .contains("client_timestamp")
        );
    }

    #[test]
    fn a_declined_upload_says_so_and_returns_the_description() {
        let mut out = Vec::new();
        write_not_uploaded(&mut out, Some("node keeps disconnecting")).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(out.starts_with("Report not uploaded."), "{out}");
        assert!(out.contains("node keeps disconnecting"), "{out}");
        assert!(out.contains("--local <PATH>"), "{out}");
        let mut out = Vec::new();
        write_not_uploaded(&mut out, None).unwrap();
        assert!(!String::from_utf8(out).unwrap().contains("description"));
        let src = include_str!("report.rs").replace("\r\n", "\n");
        let run = item_code(&src, "    pub fn run(", "\n    }\n");
        assert!(
            run.contains(
                "Delivery::NotUploaded=>{write_not_uploaded(&mutio::stderr(),report.user_message.as_deref())?}"
            ),
            "{run}"
        );
    }

    /// The whole node config, seeded field by field, is classified in
    /// `config::tests::report_redaction_classifies_every_emitted_key`.

    #[test]
    fn the_summary_names_every_part_and_counts_redactions() {
        let mut report = sample_report();
        report.config = Some(redact_config(
            "mode = \"network\"\ncipher = \"/x\"\nnonce = \"/y\"\n",
        ));
        report.network_status = Some("{}".into());
        report.user_message = Some("it broke".into());
        report.system_info.hostname = "alice-laptop".into();
        report.home_rewritten = true;
        let summary = summary_lines(&report).join("\n");
        for part in [
            "Hostname: alice-laptop (sent as is; it may contain your name)",
            "your home directory is shown as ~",
            "ring location",
            "public listening address",
            "keys of the contracts it is subscribed to",
            "Logs: ",
            "peer IP addresses",
            "Config: ",
            "2 values redacted",
            "Node diagnostics: 2 bytes",
            "Your description: 8 bytes",
        ] {
            assert!(summary.contains(part), "missing {part}:\n{summary}");
        }
        report.home_rewritten = false;
        let summary = summary_lines(&report).join("\n");
        assert!(!summary.contains("shown as ~"), "{summary}");
        assert!(summary.contains("may contain your user name"), "{summary}");
    }

    #[test]
    fn the_upload_gate_needs_yes_or_a_terminal() {
        assert_eq!(upload_gate(true, true), UploadGate::SkipPrompt);
        assert_eq!(upload_gate(true, false), UploadGate::SkipPrompt);
        assert_eq!(upload_gate(false, true), UploadGate::Ask);
        assert_eq!(upload_gate(false, false), UploadGate::Refuse);
    }

    fn answer(gate: UploadGate, input: &str) -> (Result<bool>, String) {
        let mut out = Vec::new();
        let result = upload_confirmed(
            gate,
            &mut io::Cursor::new(input.as_bytes()),
            &mut out,
            "https://reports.example/api",
        );
        (result, String::from_utf8(out).unwrap())
    }

    #[test]
    fn the_prompt_uploads_only_on_yes_and_defaults_to_no() {
        for yes in ["y\n", "Y\n", "yes\n", " YES \n", "y"] {
            let (result, prompt) = answer(UploadGate::Ask, yes);
            assert!(result.unwrap(), "{yes:?}");
            assert!(prompt.contains("https://reports.example/api"), "{prompt}");
            assert!(prompt.contains("[y/N]"), "{prompt}");
        }
        for no in ["\n", "", "n\n", "no\n", "yess\n", "sure\n", "\ny\n"] {
            assert!(!answer(UploadGate::Ask, no).0.unwrap(), "{no:?}");
        }
    }

    /// `--yes` uploads without prompting or reading, even when the input
    /// would have declined.
    #[test]
    fn yes_uploads_without_asking() {
        let (result, prompt) = answer(UploadGate::SkipPrompt, "n\n");
        assert!(result.unwrap());
        assert!(prompt.is_empty(), "{prompt}");
    }

    /// No terminal and no `--yes`: refused, without waiting on input, with a
    /// message naming both ways forward. `run` checks this before collecting.
    #[test]
    fn a_non_interactive_run_without_yes_is_refused() {
        let (result, prompt) = answer(UploadGate::Refuse, "y\n");
        let error = result.unwrap_err().to_string();
        assert!(prompt.is_empty(), "{prompt}");
        assert!(
            error.contains("--yes") && error.contains("--local"),
            "{error}"
        );
        let src = include_str!("report.rs").replace("\r\n", "\n");
        let run = item_code(&src, "    pub fn run(", "\n    }\n");
        let refuse = run
            .find("refused_before_collecting(self.local.is_some(),gate)")
            .expect("early refusal");
        let collect = run.find("self.collect_report(").expect("collection");
        assert!(refuse < collect, "{run}");
        assert!(
            run.contains("delivery(self.local.as_deref(),gate,"),
            "{run}"
        );
        assert!(refused_before_collecting(false, UploadGate::Refuse));
        assert!(!refused_before_collecting(true, UploadGate::Refuse));
        assert!(!refused_before_collecting(false, UploadGate::Ask));
        assert!(!refused_before_collecting(false, UploadGate::SkipPrompt));
    }

    fn deliver<'a>(
        local: Option<&'a Path>,
        gate: UploadGate,
        input: &str,
    ) -> (Delivery<'a>, String) {
        let mut out = Vec::new();
        let delivery = delivery(
            local,
            gate,
            &mut io::Cursor::new(input.as_bytes()),
            &mut out,
            "https://reports.example/api",
        )
        .unwrap();
        (delivery, String::from_utf8(out).unwrap())
    }

    /// Declining does not upload; `--local` saves without asking, whatever
    /// the gate, and never uploads.
    #[test]
    fn decline_does_not_upload_and_local_never_asks() {
        assert_eq!(
            deliver(None, UploadGate::Ask, "n\n").0,
            Delivery::NotUploaded
        );
        assert_eq!(
            deliver(None, UploadGate::Ask, "\n").0,
            Delivery::NotUploaded
        );
        assert_eq!(deliver(None, UploadGate::Ask, "y\n").0, Delivery::Upload);
        assert_eq!(
            deliver(None, UploadGate::SkipPrompt, "n\n").0,
            Delivery::Upload
        );
        let path = Path::new("/tmp/report.json");
        for gate in [UploadGate::Ask, UploadGate::SkipPrompt, UploadGate::Refuse] {
            let (delivery, prompt) = deliver(Some(path), gate, "y\n");
            assert_eq!(delivery, Delivery::SaveLocal(path), "{gate:?}");
            assert!(prompt.is_empty(), "{prompt}");
        }
        let src = include_str!("report.rs").replace("\r\n", "\n");
        let run = item_code(&src, "    pub fn run(", "\n    }\n");
        assert!(
            run.contains("Delivery::Upload=>{letrt=tokio::runtime::Runtime::new()?;rt.block_on(self.upload_report(&report))?;}"),
            "{run}"
        );
        assert_eq!(run.matches("upload_report(").count(), 1, "{run}");
    }

    /// The description prompt reads stdin only on a terminal, so a `--yes`
    /// script never waits on it.
    #[test]
    fn the_description_prompt_needs_a_terminal() {
        let command = |message: Option<&str>, no_message| ReportCommand {
            local: None,
            message: message.map(str::to_string),
            no_message,
            server: String::new(),
            yes: true,
        };
        assert!(command(None, false).prompts_for_description(true, true));
        assert!(!command(None, false).prompts_for_description(false, true));
        // `report --yes 2>log`: the prompt would be invisible.
        assert!(!command(None, false).prompts_for_description(true, false));
        assert!(!command(None, false).prompts_for_description(false, false));
        assert!(!command(None, true).prompts_for_description(true, true));
        assert!(!command(Some("x"), false).prompts_for_description(true, true));
    }

    #[test]
    fn yes_parses_in_both_spellings() {
        #[derive(clap::Parser)]
        struct Cli {
            #[command(flatten)]
            report: ReportCommand,
        }
        use clap::Parser;
        for args in [["report", "--yes"], ["report", "-y"]] {
            assert!(Cli::try_parse_from(args).unwrap().report.yes, "{args:?}");
        }
        assert!(!Cli::try_parse_from(["report"]).unwrap().report.yes);
    }

    #[test]
    fn an_omitted_config_is_reported_as_left_out() {
        let mut report = sample_report();
        report.config = Some(redact_config("not = toml = at all"));
        let summary = summary_lines(&report).join("\n");
        assert!(
            summary.contains("not valid TOML, so it is left out"),
            "{summary}"
        );
        assert!(!summary.contains("values redacted"), "{summary}");
    }

    /// Serialization must round-trip the new `network_status_error` field
    /// and omit it from JSON when `None` so existing report schemas stay
    /// unchanged on the server side.
    #[test]
    fn test_network_status_error_serialization() {
        let base_report = || DiagnosticReport {
            client_timestamp: "2026-04-17T00:00:00Z".to_string(),
            system_info: SystemInfo {
                os: "linux".into(),
                arch: "x86_64".into(),
                hostname: "test".into(),
            },
            version_info: VersionInfo {
                version: "0.2.46".into(),
                git_commit: "abc".into(),
                git_dirty: false,
                build_timestamp: "".into(),
            },
            logs: LogContents {
                main_log: None,
                error_log: None,
                main_log_size_bytes: 0,
                error_log_size_bytes: 0,
                main_log_original_size_bytes: 0,
                error_log_original_size_bytes: 0,
                wrapper_log: None,
                logs_error: None,
            },
            config: None,
            network_status: None,
            network_status_error: None,
            auto_update_status: None,
            user_message: None,
            home_rewritten: false,
        };

        // None case: field must be omitted from JSON so older server
        // deserializers don't see an unexpected key.
        let report = base_report();
        let json = serde_json::to_string(&report).unwrap();
        assert!(
            !json.contains("network_status_error"),
            "None should be skipped; got {json}"
        );

        // Some case: field must appear in JSON.
        let mut report = base_report();
        report.network_status_error = Some("timed out after 15s".to_string());
        let json = serde_json::to_string(&report).unwrap();
        assert!(
            json.contains("network_status_error"),
            "Some should appear in JSON; got {json}"
        );
        assert!(json.contains("timed out after 15s"));

        // Round-trip deserialization preserves the error string.
        let restored: DiagnosticReport = serde_json::from_str(&json).unwrap();
        assert_eq!(
            restored.network_status_error.as_deref(),
            Some("timed out after 15s")
        );
    }

    #[test]
    fn test_read_log_file_old_timestamps_excluded() {
        use tempfile::TempDir;

        let temp_dir = TempDir::new().unwrap();
        let log_path = temp_dir.path().join("freenet.log");

        // All timestamps are old (> 30 minutes ago) — should be filtered out
        let old_content = "\
2020-01-01T00:00:00.000000Z  INFO freenet: Old log entry 1
2020-01-01T00:00:01.000000Z  INFO freenet: Old log entry 2";
        fs::write(&log_path, old_content).unwrap();

        let (content, original_size) = read_log_file(&log_path, &mut LogProblems::default());

        assert!(
            content.is_none(),
            "Old timestamped entries should be filtered out"
        );
        assert_eq!(original_size, old_content.len() as u64);
    }

    // #5234: log collection must say why it has nothing (or not everything)
    // instead of reporting a bare `0 bytes`. These read the serialized report
    // and the printed summary, which is what a support reader sees.

    /// Collects the logs in `dir` and returns them with `logs.logs_error`.
    fn collect_from(dir: &Path) -> (LogContents, Option<String>) {
        let command = ReportCommand {
            local: None,
            message: None,
            no_message: true,
            server: String::new(),
            yes: false,
        };
        let logs = command.collect_logs(Some(dir.to_path_buf())).unwrap();
        let error = serde_json::to_value(&logs).unwrap()["logs_error"]
            .as_str()
            .map(str::to_string);
        (logs, error)
    }

    fn summary_of(logs: LogContents) -> String {
        let mut report = sample_report();
        report.logs = logs;
        summary_lines(&report).join("\n")
    }

    /// `error` is in the report and on the summary's logs line.
    fn assert_reported(logs: LogContents, error: Option<String>, expected: &[&str]) {
        let error = error.expect("the report must say why");
        let summary = summary_of(logs);
        let line = summary
            .lines()
            .find(|line| line.starts_with("  - Logs: "))
            .expect("logs line");
        for part in expected {
            assert!(error.contains(part), "{part:?} not in {error:?}");
            assert!(line.contains(part), "{part:?} not in {line:?}");
        }
    }

    #[test]
    fn a_missing_log_directory_is_reported_as_such() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("no-such-dir");
        let (logs, error) = collect_from(&dir);
        assert_reported(logs, error, &["cannot list log directory", "no-such-dir"]);
    }

    #[test]
    fn a_log_directory_that_cannot_be_listed_is_reported_once() {
        let tmp = tempfile::tempdir().unwrap();
        let not_a_dir = tmp.path().join("plain-file");
        fs::write(&not_a_dir, "x").unwrap();
        let (logs, error) = collect_from(&not_a_dir);
        // Main, error and wrapper logs all list the same directory.
        let listed = error.as_deref().unwrap_or_default();
        assert_eq!(
            listed.matches("cannot list log directory").count(),
            1,
            "{listed}"
        );
        assert!(!listed.contains("no log files found"), "{listed}");
        assert!(!listed.contains("cannot stat"), "{listed}");
        assert_reported(logs, error, &["cannot list log directory", "plain-file"]);
    }

    #[test]
    fn a_directory_without_log_files_is_reported_as_such() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("unrelated.txt"), "x").unwrap();
        let (logs, error) = collect_from(tmp.path());
        assert_reported(logs, error, &["no log files found in"]);
    }

    #[test]
    fn empty_log_files_are_reported_as_empty() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("freenet.log"), "").unwrap();
        fs::write(tmp.path().join("freenet.error.2026-10-15.log"), "").unwrap();
        let (logs, error) = collect_from(tmp.path());
        assert_reported(logs, error, &["log files are empty in"]);
    }

    /// The summary is what the upload is confirmed on, so it keeps saying what
    /// logs contain while the wrapper log is still being sent.
    #[test]
    fn a_wrapper_log_alone_keeps_the_note_on_what_logs_contain() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("freenet-wrapper.2026-10-15.log"), "x\n").unwrap();
        let (logs, error) = collect_from(tmp.path());
        assert!(logs.wrapper_log.is_some() && error.is_some());
        let summary = summary_of(logs);
        assert!(
            summary.contains("they include peer IP addresses")
                && summary.contains("incomplete: no log files found"),
            "{summary}"
        );
    }

    #[test]
    fn readable_logs_carry_no_error() {
        let tmp = tempfile::tempdir().unwrap();
        // Old entries only: the time window leaves nothing, which the summary
        // already explains with the size on disk, so it is not an error.
        fs::write(
            tmp.path().join("freenet.log"),
            "2020-01-01T00:00:00.000000Z  INFO freenet: old\n",
        )
        .unwrap();
        let (logs, error) = collect_from(tmp.path());
        assert_eq!(error, None);
        let json = serde_json::to_string(&logs).unwrap();
        assert!(!json.contains("logs_error"), "{json}");
        assert!(summary_of(logs).contains("on disk"));
    }

    #[cfg(unix)]
    #[test]
    fn a_log_file_that_cannot_be_examined_is_reported() {
        let tmp = tempfile::tempdir().unwrap();
        // A symlink to itself: listed, but `stat` fails. The undated file is
        // looked up by name, the dated one is found by listing.
        for name in ["freenet.log", "freenet.2026-10-15.log"] {
            let dir = tmp.path().join(name.replace('.', "-"));
            fs::create_dir(&dir).unwrap();
            std::os::unix::fs::symlink(name, dir.join(name)).unwrap();
            let (logs, error) = collect_from(&dir);
            assert_reported(logs, error, &["cannot stat", name]);
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_log_file_that_cannot_be_opened_is_reported_beside_the_readable_ones() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("freenet.log"), "readable line\n").unwrap();
        for name in ["freenet.error.log", "freenet-wrapper.2026-10-15.log"] {
            let locked = tmp.path().join(name);
            fs::write(&locked, "secret line\n").unwrap();
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
            if fs::File::open(&locked).is_ok() {
                return; // Running as root: permissions do not apply.
            }
        }
        let (logs, error) = collect_from(tmp.path());
        assert_eq!(logs.main_log.as_deref(), Some("readable line"));
        let summary = summary_of(collect_from(tmp.path()).0);
        assert!(
            summary.contains("they include peer IP addresses") && summary.contains("incomplete: "),
            "{summary}"
        );
        assert_reported(
            logs,
            error,
            &[
                "cannot open",
                "freenet.error.log",
                "freenet-wrapper.2026-10-15.log",
                "Permission denied",
            ],
        );
    }

    /// A directory named like a log opens but cannot be read, and every read
    /// fails again, so skipping the failed line would never finish.
    #[test]
    fn a_log_file_that_cannot_be_read_is_reported_and_does_not_hang() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir(tmp.path().join("freenet.log")).unwrap();
        let dir = tmp.path().to_path_buf();
        let (sent, received) = std::sync::mpsc::channel();
        std::thread::spawn(move || sent.send(collect_from(&dir)).ok());
        let (logs, error) = received
            .recv_timeout(StdDuration::from_secs(30))
            .expect("log collection did not finish");
        assert_reported(logs, error, &["cannot ", "freenet.log"]);
    }

    #[test]
    fn a_line_that_is_not_utf8_is_skipped_without_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("freenet.log"), b"before\n\xff\xfe\nafter\n").unwrap();
        let (logs, error) = collect_from(tmp.path());
        assert_eq!(logs.main_log.as_deref(), Some("before\nafter"));
        assert_eq!(error, None);
    }

    #[cfg(unix)]
    #[test]
    fn many_failing_log_files_are_summarised() {
        let tmp = tempfile::tempdir().unwrap();
        for day in 10..20 {
            let name = format!("freenet.2026-10-{day}.log");
            std::os::unix::fs::symlink(&name, tmp.path().join(&name)).unwrap();
        }
        let (_, error) = collect_from(tmp.path());
        let error = error.expect("the report must say why");
        assert_eq!(error.matches("cannot stat").count(), 3, "{error}");
        assert!(error.ends_with("; and 7 more"), "{error}");
    }

    #[test]
    fn the_log_error_is_sanitized_like_the_logs() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("sentinel-home");
        let mut report = sample_report();
        report.logs = collect_from(&home.join("state")).0;
        let home = home.to_str().unwrap().to_string();
        sanitize_report(&mut report, &[home], &[]);
        let json = serde_json::to_value(&report).unwrap();
        let error = json["logs"]["logs_error"]
            .as_str()
            .expect("the report must say why");
        assert!(error.contains('~'), "{error}");
        assert!(!error.contains("sentinel-home"), "{error}");
    }
}
