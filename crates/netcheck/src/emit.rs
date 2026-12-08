//! `netcheck emit`: read a run's report and publish it to an OTLP collector.
//!
//! Separate from the check itself, and deliberately so: netcheck measures,
//! this decides which failures are severe, and the collector transports. What
//! counts as severe is deployment policy, not a property of the network.
//!
//! It lives in this crate rather than in a script because the translation
//! between the report and the published schema is the kind of coupling nothing
//! external can verify: reading the report back with [`OpReport`] and
//! [`RunMeta`], the structs that wrote it, makes a renamed field a compile
//! error instead of a silently missing column on a dashboard.

use std::io::Read;

use anyhow::{Context, Result};
use serde::Serialize;

use crate::EmitArgs;
use crate::report::{OpReport, RunMeta};
use crate::scenarios::put_get;

/// Dimensions whose failure is expected to happen occasionally and must not
/// page anyone, per scenario.
///
/// Keyed by scenario because a dimension label means whatever its own check
/// means by it: `put_get`'s retention windows are soft, since the hosting
/// cache is a byte-budget LRU and evicting a contract nobody wants is correct
/// behaviour rather than an outage. Another check reusing the label "24h"
/// must not inherit that.
///
/// A scenario absent here has no soft dimensions, so any failure is hard.
/// That is the safe default: a new check that fails, fails.
fn soft_dimensions(scenario: &str) -> &'static [&'static str] {
    if scenario == put_get::SCENARIO {
        &[
            "24h",
            "48h",
            "7d",
            "15d",
            "24h-untouched",
            "48h-untouched",
            "7d-untouched",
            "15d-untouched",
        ]
    } else {
        &[]
    }
}

/// Dimensions whose failure is the harness's own, per scenario: the check
/// could not take its measurement, so the night says nothing about the
/// network. Such a failure publishes as `error`, unless a hard failure
/// elsewhere in the run already makes it a `fail`.
fn harness_dimensions(scenario: &str) -> &'static [&'static str] {
    if scenario == put_get::SCENARIO {
        &[put_get::JOIN_HARNESS_DIMENSION]
    } else {
        &[]
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Verdict {
    Pass,
    /// Only soft dimensions failed. A metric, not a page.
    Degraded,
    /// A hard operation failed.
    Fail,
    /// The check never ran, so it says nothing about the network.
    Error,
}

/// Numeric form of a dimension label, for ordering and plotting. Labels that
/// are not a duration (a hop, a phase) have none, and the consumer falls back
/// to showing the label as it is.
fn dimension_secs(dimension: &str) -> Option<i64> {
    let base = dimension.strip_suffix("-untouched").unwrap_or(dimension);
    let (value, unit) = base.split_at(base.len().checked_sub(1)?);
    let mult = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => return None,
    };
    value.parse::<i64>().ok().map(|n| n * mult)
}

#[derive(Serialize)]
struct CheckOp<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    scenario: &'a str,
    run_id: &'a str,
    vantage: &'a str,
    op: &'a str,
    /// Position of this operation in the order the run executed. Every record
    /// of a run is published with the same timestamp, so this is the only thing
    /// that says which came first.
    seq: usize,
    dimension: &'a str,
    dimension_secs: Option<i64>,
    contract_key: &'a str,
    ok: bool,
    latency_ms: u128,
    bytes: usize,
    /// Errors this operation attributed to another contract and skipped.
    errors_ignored: usize,
    error: Option<&'a str>,
    extra: serde_json::Value,
}

#[derive(Serialize)]
struct CheckRun<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    scenario: &'a str,
    run_id: &'a str,
    vantage: &'a str,
    duration_ms: u128,
    verdict: Verdict,
    ops_total: usize,
    ops_failed: usize,
    software_version: &'a str,
    conditions: serde_json::Value,
}

/// A parsed report: the run line, if it was reached, plus every operation.
#[derive(Default)]
pub struct ParsedReport {
    pub run: Option<RunMeta>,
    pub ops: Vec<OpReport>,
}

pub fn parse_report(input: &str) -> ParsedReport {
    let mut parsed = ParsedReport::default();
    for line in input.lines() {
        let line = line.trim();
        if !line.starts_with('{') {
            continue;
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        match value.get("event").and_then(|e| e.as_str()) {
            Some("run") => {
                if let Ok(run) = serde_json::from_value(value) {
                    parsed.run = Some(run);
                }
            }
            Some("op") => {
                if let Ok(op) = serde_json::from_value(value) {
                    parsed.ops.push(op);
                }
            }
            _ => {}
        }
    }
    parsed
}

pub fn verdict(scenario: &str, ops: &[OpReport], exit_code: i32) -> Verdict {
    let soft = soft_dimensions(scenario);
    let harness = harness_dimensions(scenario);
    let (mut hard, mut degraded, mut harness_failed) = (0usize, 0usize, 0usize);
    for op in ops.iter().filter(|o| !o.ok) {
        if soft.contains(&op.age.as_str()) {
            degraded += 1;
        } else if harness.contains(&op.age.as_str()) {
            harness_failed += 1;
        } else {
            hard += 1;
        }
    }
    if hard > 0 {
        Verdict::Fail
    } else if harness_failed > 0 {
        // The measurement was not taken, so a soft failure alongside it
        // cannot describe the night either.
        Verdict::Error
    } else if degraded > 0 {
        Verdict::Degraded
    } else if exit_code != 0 {
        // Exited non-zero with nothing to blame it on: the check could not
        // run at all.
        Verdict::Error
    } else {
        Verdict::Pass
    }
}

/// Attributes carry routing only, and always as strings: a consumer reading
/// attribute values as string-or-double turns a boolean into a null. The
/// payload belongs in the body.
fn log_record<T: Serialize>(
    event_type: &str,
    vantage: &str,
    timestamp_ns: u128,
    body: &T,
) -> Result<serde_json::Value> {
    Ok(serde_json::json!({
        "timeUnixNano": timestamp_ns.to_string(),
        "body": { "stringValue": serde_json::to_string(body)? },
        "attributes": [
            { "key": "event_type", "value": { "stringValue": event_type } },
            { "key": "vantage", "value": { "stringValue": vantage } },
        ],
    }))
}

/// One `netcheck_op` record per operation. An operation that names its own
/// vantage is published under it; the rest under the run's.
fn op_records(
    ops: &[OpReport],
    scenario: &str,
    run_id: &str,
    run_vantage: &str,
    now_ns: u128,
) -> Result<Vec<serde_json::Value>> {
    let mut records = Vec::with_capacity(ops.len() + 1);
    for op in ops {
        let vantage = op.vantage.as_deref().unwrap_or(run_vantage);
        records.push(log_record(
            "netcheck_op",
            vantage,
            now_ns,
            &CheckOp {
                kind: "netcheck_op",
                scenario,
                run_id,
                vantage,
                op: &op.op,
                seq: op.seq,
                dimension: &op.age,
                dimension_secs: dimension_secs(&op.age),
                contract_key: &op.key,
                ok: op.ok,
                latency_ms: op.latency_ms,
                bytes: op.size,
                errors_ignored: op.errors_ignored,
                error: op.error.as_deref(),
                extra: serde_json::json!({ "label": op.label }),
            },
        )?);
    }
    Ok(records)
}

pub async fn run(args: EmitArgs) -> Result<bool> {
    let mut input = String::new();
    std::io::stdin()
        .read_to_string(&mut input)
        .context("reading the report on stdin")?;
    let parsed = parse_report(&input);
    if parsed.run.is_none() && parsed.ops.is_empty() {
        anyhow::bail!("no netcheck report found on stdin");
    }

    let run_meta = parsed.run.unwrap_or_default();
    // The scenario belongs to the run, not to how this was invoked: reading it
    // from the report means a second check cannot be filed under the first
    // because someone forgot a flag.
    let scenario = if run_meta.scenario.is_empty() {
        args.scenario.clone()
    } else {
        run_meta.scenario.clone()
    };
    let run_id = if run_meta.run_id.is_empty() {
        "unknown".to_string()
    } else {
        run_meta.run_id.clone()
    };
    let verdict = verdict(&scenario, &parsed.ops, args.exit_code);
    let failed = parsed.ops.iter().filter(|o| !o.ok).count();
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .context("system clock before epoch")?
        .as_nanos();

    let mut records = op_records(&parsed.ops, &scenario, &run_id, &args.vantage, now_ns)?;
    records.push(log_record(
        "netcheck_run",
        &args.vantage,
        now_ns,
        &CheckRun {
            kind: "netcheck_run",
            scenario: &scenario,
            run_id: &run_id,
            vantage: &args.vantage,
            duration_ms: run_meta.duration_ms,
            verdict,
            ops_total: parsed.ops.len(),
            ops_failed: failed,
            software_version: &run_meta.freenet_version,
            conditions: serde_json::json!({
                "gateway_ws": run_meta.gateway_ws,
                "pinned_gateways": run_meta.pinned_gateways,
                "ephemeral_peers": run_meta.ephemeral_peers,
                "exit_code": args.exit_code,
                // The marker for the ordering-methodology change. Unlike
                // `seq`/`errors_ignored`, this one is NOT blocked on a fixed
                // column list -- `conditions` is free-form JSON -- so there is
                // no reason for the dashboard's verdict series to carry no
                // record of the change. Null on runs from before the shuffle.
                "order_seed": run_meta.order_seed,
                "put_get_gap_ms": run_meta.put_get_gap_ms,
                "ephemeral_addr": run_meta.ephemeral_addr,
                "ephemeral_location": run_meta.ephemeral_location,
            }),
        },
    )?);

    let payload = serde_json::json!({
        "resourceLogs": [{ "scopeLogs": [{ "logRecords": records }] }]
    });
    eprintln!(
        "netcheck emit: run {run_id} ({scenario}), {} operations, {failed} failed",
        parsed.ops.len()
    );

    if args.dry_run {
        println!("{}", serde_json::to_string_pretty(&payload)?);
        return Ok(true);
    }

    let url = format!("{}/v1/logs", args.endpoint.trim_end_matches('/'));
    let response = reqwest::Client::new()
        .post(&url)
        .json(&payload)
        .send()
        .await
        .with_context(|| format!("posting to {url}"))?;
    anyhow::ensure!(
        response.status().is_success(),
        "collector at {url} returned {}",
        response.status()
    );
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(op: &str, age: &str, ok: bool) -> OpReport {
        OpReport {
            seq: 3,
            op: op.to_string(),
            age: age.to_string(),
            label: "small-0".to_string(),
            key: "abc123".to_string(),
            ok,
            latency_ms: 42,
            size: 123,
            errors_ignored: 2,
            error: (!ok).then(|| "boom".to_string()),
            vantage: None,
        }
    }

    /// The reason this lives in the crate: a report written by `Report::push`
    /// must parse back into the same values. Rename a field in `OpReport` and
    /// this fails, instead of a column silently going blank downstream.
    #[test]
    fn a_report_round_trips_through_the_parser() {
        let written = op("get", "7d", false);
        let line = crate::report::op_line(&written).expect("serializes");
        let parsed = parse_report(&line);
        assert_eq!(parsed.ops.len(), 1);
        let read = &parsed.ops[0];
        assert_eq!(read.op, written.op);
        assert_eq!(read.age, written.age);
        assert_eq!(read.key, written.key);
        assert_eq!(read.ok, written.ok);
        assert_eq!(read.size, written.size);
        assert_eq!(read.error, written.error);
        assert_eq!(read.seq, written.seq);
        assert_eq!(read.errors_ignored, written.errors_ignored);
    }

    #[test]
    fn run_metadata_round_trips_and_carries_the_scenario() {
        let written = RunMeta::new(
            put_get::SCENARIO,
            "20260726-030000".to_string(),
            "ws://127.0.0.1:7509".to_string(),
            "0.2.108".to_string(),
            vec!["1.2.3.4:31337,ff".to_string()],
        );
        let parsed = parse_report(&crate::report::run_line(&written).expect("serializes"));
        let read = parsed.run.expect("run line parsed");
        assert_eq!(read.scenario, put_get::SCENARIO);
        assert_eq!(read.run_id, "20260726-030000");
        assert_eq!(read.pinned_gateways, written.pinned_gateways);
    }

    #[test]
    fn non_report_lines_are_ignored() {
        let parsed = parse_report("compiling netcheck\n{not json\n\nnetcheck summary: 8/8\n");
        assert!(parsed.run.is_none());
        assert!(parsed.ops.is_empty());
    }

    #[test]
    fn a_hard_failure_outranks_a_soft_one() {
        let ops = [op("get", "7d", false), op("put", "0h", false)];
        assert_eq!(verdict(put_get::SCENARIO, &ops, 0), Verdict::Fail);
    }

    #[test]
    fn only_soft_failures_are_degraded() {
        let ops = [op("get", "7d", false), op("get", "0h", true)];
        assert_eq!(verdict(put_get::SCENARIO, &ops, 0), Verdict::Degraded);
        let ops_15d = [op("get", "15d", false), op("get", "0h", true)];
        assert_eq!(verdict(put_get::SCENARIO, &ops_15d, 0), Verdict::Degraded);
    }

    /// Drift guard: every retention window in `manifest::WINDOWS` must be soft
    /// for `put_get` and parseable by `dimension_secs`, so adding or renaming a
    /// window in `manifest.rs` cannot silently turn it into a hard page.
    #[test]
    fn every_manifest_window_is_soft_and_parseable() {
        let soft = soft_dimensions(put_get::SCENARIO);
        for &(label, _, _) in crate::manifest::WINDOWS {
            let untouched = format!("{label}-untouched");
            for dim in [label, untouched.as_str()] {
                assert!(
                    soft.contains(&dim),
                    "manifest window {dim:?} is missing from soft_dimensions(put_get)"
                );
                assert!(
                    dimension_secs(dim).is_some(),
                    "manifest window {dim:?} is not parseable by dimension_secs"
                );
                let ops = [op("get", dim, false), op("get", "0h", true)];
                assert_eq!(verdict(put_get::SCENARIO, &ops, 0), Verdict::Degraded);
                assert_eq!(verdict("update_propagation", &ops, 0), Verdict::Fail);
            }
            assert_eq!(
                dimension_secs(&untouched),
                dimension_secs(label),
                "untouched dimension must parse to the same duration as its base window"
            );
        }
    }

    #[test]
    fn a_clean_run_passes_and_a_failed_start_is_an_error() {
        let ops = [op("get", "0h", true)];
        assert_eq!(verdict(put_get::SCENARIO, &ops, 0), Verdict::Pass);
        assert_eq!(verdict(put_get::SCENARIO, &[], 1), Verdict::Error);
    }

    /// A getter that could not take the measurement is an `error`; one that
    /// ran and could not join is a `fail`. A failed PUT still makes the night
    /// a `fail` whatever the getter did.
    #[test]
    fn a_harness_join_failure_is_an_error_and_a_network_one_a_failure() {
        let harness = op(put_get::JOIN_OP, put_get::JOIN_HARNESS_DIMENSION, false);
        let network = op(put_get::JOIN_OP, put_get::JOIN_DIMENSION, false);
        assert_eq!(
            verdict(put_get::SCENARIO, std::slice::from_ref(&harness), 1),
            Verdict::Error
        );
        assert_eq!(verdict(put_get::SCENARIO, &[network], 1), Verdict::Fail);
        assert_eq!(
            verdict(
                put_get::SCENARIO,
                &[harness.clone(), op("put", "0h", false)],
                1
            ),
            Verdict::Fail
        );
        // Another scenario reusing the label does not inherit the exemption.
        assert_eq!(verdict("update_propagation", &[harness], 1), Verdict::Fail);
    }

    /// A scenario nobody has classified must not inherit another's leniency.
    #[test]
    fn an_unknown_scenario_has_no_soft_dimensions() {
        let ops = [op("get", "7d", false)];
        assert_eq!(verdict("update_propagation", &ops, 0), Verdict::Fail);
    }

    #[test]
    fn dimension_secs_reads_durations_and_declines_the_rest() {
        assert_eq!(dimension_secs("0h"), Some(0));
        assert_eq!(dimension_secs("24h"), Some(86_400));
        assert_eq!(dimension_secs("7d"), Some(604_800));
        assert_eq!(dimension_secs("15d"), Some(1_296_000));
        assert_eq!(dimension_secs("hop-1"), None);
        assert_eq!(dimension_secs(""), None);
    }

    /// The OTLP half of the report is hand-mirrored from `OpReport` into
    /// `CheckOp`, field by field, inside `run`. Nothing type-checks that the
    /// mirror is faithful: replacing `seq: op.seq` with `seq: 0` compiles,
    /// clippy-passes, and leaves every other test in this crate green, because
    /// the only round-trip test covers the jsonl artifact and not the
    /// published record.
    ///
    /// That is the "manually-mirrored telemetry field" shape in
    /// `.claude/rules/bug-prevention-patterns.md`, whose prescribed remedy is a
    /// source-scrape pin in the emitting module. `seq` in particular has no
    /// second source: every record of a run is published with the same
    /// timestamp, so a zeroed `seq` loses the run's order with no error
    /// anywhere.
    #[test]
    fn the_published_record_mirrors_the_reports_seq_and_errors_ignored() {
        let src = include_str!("emit.rs");
        let tests_at = src
            .find("\n#[cfg(test)]\nmod ")
            .map(|i| i + 1)
            .expect("test module not located — this guard cannot verify anything");
        let sig = "fn op_records(";
        let at = src.find(sig).expect("emit::op_records not found");
        assert!(
            at < tests_at,
            "anchor matched inside the test module — this pin would scrape its own source"
        );
        // Bound to `run`'s own body. Slicing to the test module instead would
        // be tight only for as long as `run` is the last item in the file: add
        // a function after it and the window silently widens, at which point
        // this pin passes with the mirrors living in that new function while
        // `CheckOp` is zeroed.
        let after_sig = &src[at + sig.len()..];
        let end = after_sig
            .find("\n}\n")
            .expect("could not locate the end of emit::op_records");
        let body = &after_sig[..end];
        for mirror in ["seq: op.seq,", "errors_ignored: op.errors_ignored,"] {
            assert!(
                body.contains(mirror),
                "`{mirror}` is gone from the CheckOp built in `op_records`. The published record no \
                 longer carries what the report recorded, and no other test in this crate can \
                 tell: substituting a literal for either field is invisible to all of them."
            );
        }
    }

    fn vantage_of(record: &serde_json::Value) -> (String, String) {
        let attr = record["attributes"]
            .as_array()
            .expect("attributes")
            .iter()
            .find(|a| a["key"] == "vantage")
            .expect("vantage attribute")["value"]["stringValue"]
            .as_str()
            .expect("string")
            .to_string();
        let body: serde_json::Value =
            serde_json::from_str(record["body"]["stringValue"].as_str().expect("body"))
                .expect("body json");
        (attr, body["vantage"].as_str().expect("vantage").to_string())
    }

    #[test]
    fn an_op_that_ran_elsewhere_is_published_under_its_own_vantage() {
        // The nightly PUTs on the gateway host and GETs from a hosted runner;
        // publishing the PUTs under the GETs' vantage would file nova's
        // latencies under a machine that never made them.
        let mut put = op("put", "0h", true);
        put.vantage = Some("nova".to_string());
        let get = op("get", "0h", true);
        let records = op_records(&[put, get], "put_get", "r", "github-hosted", 0).expect("records");
        let n = "nova".to_string();
        let g = "github-hosted".to_string();
        assert_eq!(vantage_of(&records[0]), (n.clone(), n));
        assert_eq!(vantage_of(&records[1]), (g.clone(), g));
    }
}
