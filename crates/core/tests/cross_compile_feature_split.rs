//! Recurrence guard for the freenet/fdev build split and the release-CI
//! no-`testing`-feature assertions in `.github/workflows/cross-compile.yml`.
//!
//! Context (PR #4605 / the 0.2.81 telemetry blackout / issue #6748): `fdev`
//! depends on `freenet` with `features = ["testing"]`. If the cross-compile
//! workflow compiles `freenet` and `fdev` in the SAME `cargo build` invocation
//! -- either explicitly (`-p freenet -p fdev`) or implicitly (a bare `cargo
//! build` that compiles the whole workspace, the original macOS/Windows form) --
//! Cargo resolver-v2 feature unification turns the `testing` feature ON for the
//! SHIPPED `freenet` binary.
//!
//! This test file pins three layers of defense:
//! 1. Every `cargo build` in `cross-compile.yml` compiles `freenet` and `fdev`
//!    separately.
//! 2. Every platform build job in `cross-compile.yml` (auto-discovered from
//!    `-p freenet` builds so new targets fail closed) plus the native Intel
//!    `verify-x86_64-macos` job runs `scripts/check-no-testing-feature.sh`
//!    unconditionally (exact command line, no job/step `continue-on-error:`,
//!    no step `if:`) against its `freenet` binary after compiling and before
//!    uploading:
//!    - after ad-hoc `codesign` on `build-arm64-macos` (Apple Silicon kills
//!      unsigned binaries);
//!    - before `azure/login` on `build-x86_64-windows` (Authenticode signing
//!      only appends a PE signature table and cannot alter compiled Rust
//!      features; failing before signing avoids spending Azure signing quota
//!      on a broken build and keeps the check active on `main` pushes) with
//!      explicit `shell: bash`;
//!    - after `actions/download-artifact` on `verify-x86_64-macos`.
//! 3. Against the real compiled `freenet` binary (`CARGO_BIN_EXE_freenet`),
//!    `freenet build-info` and `scripts/check-no-testing-feature.sh` (`--run`
//!    and `--static`) pass when compiled without `testing` and FAIL with exit
//!    code 1 (without dual-marker output) when compiled with `testing` (the
//!    negative test executed on every PR by `Unit & Integration` CI, which
//!    compiles with `--features ...,testing,...`).

use std::path::PathBuf;
use std::process::Command;

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace layout: crates/core/../../ should resolve")
        .to_path_buf()
}

fn cross_compile_yml() -> String {
    let path = workspace_root().join(".github/workflows/cross-compile.yml");
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read {path:?}: {e}"))
        .replace("\r\n", "\n")
}

/// All top-level job blocks `(job_name, start_line, end_line)` under `jobs:`.
fn all_jobs(yml: &str) -> Vec<(String, usize, usize)> {
    let lines: Vec<&str> = yml.lines().collect();
    let Some(jobs_idx) = lines.iter().position(|l| l.trim_end() == "jobs:") else {
        return Vec::new();
    };
    let mut headers: Vec<(String, usize)> = Vec::new();
    let mut jobs_end = lines.len();
    for (i, line) in lines.iter().enumerate().skip(jobs_idx + 1) {
        let trimmed_start = line.trim_start();
        if trimmed_start.is_empty() || trimmed_start.starts_with('#') {
            continue;
        }
        if !line.starts_with(' ') {
            // Left the `jobs:` top-level mapping.
            jobs_end = i;
            break;
        }
        if line.starts_with("  ") && !line.starts_with("   ") {
            let code = line.split('#').next().unwrap_or(line).trim_end();
            if code.ends_with(':') {
                let name = code.trim().trim_end_matches(':').to_string();
                headers.push((name, i));
            }
        }
    }
    let mut out = Vec::with_capacity(headers.len());
    for (idx, (name, start)) in headers.iter().enumerate() {
        let end = headers
            .get(idx + 1)
            .map(|(_, next_start)| *next_start)
            .unwrap_or(jobs_end);
        out.push((name.clone(), *start, end));
    }
    out
}

/// Line range `[start, end)` of a top-level job block (jobs sit at indent 2).
fn job_range(yml: &str, job: &str) -> Result<(usize, usize), String> {
    all_jobs(yml)
        .into_iter()
        .find(|(name, _, _)| name == job)
        .map(|(_, start, end)| (start, end))
        .ok_or_else(|| format!("job `{job}` not found in cross-compile.yml"))
}

/// Line range `[start, end)` of the step block containing `line_idx` inside
/// `job_range` (steps begin with `      - ` at indent 6).
fn step_range(yml: &str, range: (usize, usize), line_idx: usize) -> Result<(usize, usize), String> {
    let lines: Vec<&str> = yml.lines().collect();
    let start = (range.0..=line_idx)
        .rev()
        .find(|i| lines[*i].starts_with("      - "))
        .ok_or_else(|| {
            format!(
                "could not locate enclosing step header for line {}",
                line_idx + 1
            )
        })?;
    let end = (start + 1..range.1)
        .find(|i| lines[*i].starts_with("      - "))
        .unwrap_or(range.1);
    Ok((start, end))
}

fn non_comment_hits(yml: &str, range: (usize, usize), needle: &str) -> Vec<usize> {
    let lines: Vec<&str> = yml.lines().collect();
    (range.0..range.1)
        .filter(|i| lines[*i].contains(needle) && !lines[*i].trim_start().starts_with('#'))
        .collect()
}

/// Exact command-line match for a `check-no-testing-feature.sh` invocation
/// (`run: bash <cmd>` or `bash <cmd>` inside a block scalar). Rejects trailing
/// neutering such as `|| true`, `; true`, `| cat`, `! bash ...`, or prefix
/// overlaps (`target/release/freenet` vs `target/release/freenet.exe`).
fn exact_gate_command_hits(yml: &str, range: (usize, usize), expected_cmd: &str) -> Vec<usize> {
    let lines: Vec<&str> = yml.lines().collect();
    let inline = format!("run: bash {expected_cmd}");
    let block = format!("bash {expected_cmd}");
    (range.0..range.1)
        .filter(|i| {
            let trimmed = lines[*i].trim();
            trimmed == inline || trimmed == block
        })
        .collect()
}

/// True when `line` is a non-comment `cargo build` invocation selecting the
/// exact package `pkg` (e.g. `-p freenet` without matching `-p freenet-release-sign`).
fn line_builds_package(line: &str, pkg: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.starts_with('#') || !trimmed.contains("cargo build") {
        return false;
    }
    fn clean(tok: &str) -> &str {
        tok.trim_end_matches([';', '&', '|'])
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let flag_pair = tokens
        .windows(2)
        .any(|w| (w[0] == "-p" || w[0] == "--package") && clean(w[1]) == pkg);
    let attached = tokens.iter().any(|t| {
        let t = clean(t);
        t.strip_prefix("--package=") == Some(pkg) || t.strip_prefix("-p") == Some(pkg)
    });
    flag_pair || attached
}

/// Assert the job and enclosing step block are unconditional and cannot swallow failures.
fn check_gate_step_not_neutered(
    yml: &str,
    job: &str,
    job_rng: (usize, usize),
    check_line: usize,
    require_shell_bash: bool,
) -> Result<(), String> {
    let lines: Vec<&str> = yml.lines().collect();

    // Reject job-level `continue-on-error:` (indent 4).
    for (idx, line) in lines.iter().enumerate().take(job_rng.1).skip(job_rng.0) {
        if line.starts_with("    ")
            && !line.starts_with("     ")
            && line.trim_start().starts_with("continue-on-error:")
        {
            return Err(format!(
                "job `{job}` (line {}) sets job-level `continue-on-error:`",
                idx + 1
            ));
        }
    }

    let step_rng = step_range(yml, job_rng, check_line)?;

    let mut saw_shell_bash = false;
    for (idx, line) in lines.iter().enumerate().take(step_rng.1).skip(step_rng.0) {
        let trimmed = line.trim();
        if trimmed.starts_with('#') {
            continue;
        }
        // Step-level YAML keys sit at indent 8 (or indent 6 after `- `).
        let is_step_key = (line.starts_with("        ") && !line.starts_with("         "))
            || line.starts_with("      - ");
        if !is_step_key {
            continue;
        }
        let key_part = trimmed.strip_prefix("- ").unwrap_or(trimmed);
        if key_part.starts_with("continue-on-error:") {
            return Err(format!(
                "job `{job}` check-no-testing-feature step (line {}) sets `continue-on-error:`",
                idx + 1
            ));
        }
        if key_part.starts_with("if:") {
            return Err(format!(
                "job `{job}` check-no-testing-feature step (line {}) is gated by `if:`",
                idx + 1
            ));
        }
        if key_part == "shell: bash" {
            saw_shell_bash = true;
        }
    }

    if require_shell_bash && !saw_shell_bash {
        return Err(format!(
            "job `{job}` check-no-testing-feature step (line {}) must declare `shell: bash` on Windows",
            check_line + 1
        ));
    }

    Ok(())
}

/// Verify that every shipped-binary build job in `cross-compile.yml` (and the
/// native Intel `verify-x86_64-macos` job) checks the `freenet` binary with
/// `scripts/check-no-testing-feature.sh` using the expected mode and ordering.
fn check_no_testing_feature_gates(yml: &str) -> Result<(), String> {
    let build_jobs = [
        (
            "build-x86_64-linux",
            "scripts/check-no-testing-feature.sh --run target/x86_64-unknown-linux-musl/release/freenet",
        ),
        (
            "build-arm64-linux",
            "scripts/check-no-testing-feature.sh --run target/aarch64-unknown-linux-musl/release/freenet",
        ),
        (
            "build-arm64-macos",
            "scripts/check-no-testing-feature.sh --run target/release/freenet",
        ),
        (
            "build-x86_64-macos",
            "scripts/check-no-testing-feature.sh --static target/x86_64-apple-darwin/release/freenet",
        ),
        (
            "build-x86_64-windows",
            "scripts/check-no-testing-feature.sh --run target/release/freenet.exe",
        ),
    ];

    // Auto-discover every job in cross-compile.yml that builds `-p freenet` so
    // adding a new release target fails closed unless it is gated here too.
    let lines: Vec<&str> = yml.lines().collect();
    for (job_name, start, end) in all_jobs(yml) {
        let builds_freenet = (start..end).any(|i| line_builds_package(lines[i], "freenet"));
        if builds_freenet && !build_jobs.iter().any(|(known, _)| *known == job_name) {
            return Err(format!(
                "job `{job_name}` builds `-p freenet` in cross-compile.yml but is not listed \
                 in check_no_testing_feature_gates; add a `check-no-testing-feature.sh` step \
                 and register `{job_name}` in this guard"
            ));
        }
    }

    for (job, expected_cmd) in build_jobs {
        let range = job_range(yml, job)?;
        let check_hits = exact_gate_command_hits(yml, range, expected_cmd);
        if check_hits.len() != 1 {
            return Err(format!(
                "job `{job}` must run `{expected_cmd}` verbatim once (found {} hits)",
                check_hits.len()
            ));
        }
        let check_line = check_hits[0];

        check_gate_step_not_neutered(yml, job, range, check_line, job == "build-x86_64-windows")?;

        let build_hits = non_comment_hits(yml, range, "cargo build");
        if build_hits.is_empty() {
            return Err(format!("job `{job}` has no `cargo build` step"));
        }
        for build_line in build_hits {
            if check_line < build_line {
                return Err(format!(
                    "job `{job}` checks no-testing-feature (line {}) BEFORE cargo build (line {})",
                    check_line + 1,
                    build_line + 1
                ));
            }
        }

        let upload_hits = non_comment_hits(yml, range, "actions/upload-artifact");
        if upload_hits.is_empty() {
            return Err(format!("job `{job}` has no `actions/upload-artifact` step"));
        }
        for upload_line in upload_hits {
            if check_line > upload_line {
                return Err(format!(
                    "job `{job}` checks no-testing-feature (line {}) AFTER upload-artifact (line {})",
                    check_line + 1,
                    upload_line + 1
                ));
            }
        }

        if job == "build-arm64-macos" {
            let sign_hits =
                non_comment_hits(yml, range, "codesign -s - --force target/release/freenet");
            if sign_hits.len() != 1 {
                return Err(format!(
                    "job `{job}` missing ad-hoc codesign for target/release/freenet"
                ));
            }
            if check_line < sign_hits[0] {
                return Err(format!(
                    "job `{job}` runs check-no-testing-feature.sh (line {}) BEFORE ad-hoc codesign (line {}); Apple Silicon kills unsigned binaries",
                    check_line + 1,
                    sign_hits[0] + 1
                ));
            }
        }

        if job == "build-x86_64-windows" {
            let azure_hits = non_comment_hits(yml, range, "azure/login");
            if azure_hits.len() != 1 {
                return Err(format!("job `{job}` missing `azure/login` step"));
            }
            if check_line > azure_hits[0] {
                return Err(format!(
                    "job `{job}` runs check-no-testing-feature.sh (line {}) AFTER azure/login (line {}); fail before spending Azure signing quota",
                    check_line + 1,
                    azure_hits[0] + 1
                ));
            }
        }
    }

    // Native Intel verification on release tags must also execute `--run` on
    // the cross-compiled x86_64 macOS artifact after downloading it.
    let intel_range = job_range(yml, "verify-x86_64-macos")?;
    let intel_hits = exact_gate_command_hits(
        yml,
        intel_range,
        "scripts/check-no-testing-feature.sh --run _bin/freenet",
    );
    if intel_hits.len() != 1 {
        return Err(format!(
            "job `verify-x86_64-macos` must run `scripts/check-no-testing-feature.sh --run _bin/freenet` verbatim once (found {})",
            intel_hits.len()
        ));
    }
    let intel_line = intel_hits[0];
    check_gate_step_not_neutered(yml, "verify-x86_64-macos", intel_range, intel_line, false)?;
    let dl_hits = non_comment_hits(yml, intel_range, "actions/download-artifact");
    if dl_hits.len() != 1 || intel_line < dl_hits[0] {
        return Err(format!(
            "job `verify-x86_64-macos` must run check-no-testing-feature.sh (line {}) AFTER download-artifact",
            intel_line + 1
        ));
    }

    Ok(())
}

#[test]
fn freenet_and_fdev_build_in_separate_cargo_invocations() {
    let yml = cross_compile_yml();

    // Real build commands only: skip comment lines (YAML `#` and shell `#`
    // inside `run:` blocks both start with `#` after trimming) so the prose
    // that documents this very regression doesn't trip the guard.
    let build_lines: Vec<&str> = yml
        .lines()
        .map(str::trim)
        .filter(|l| l.contains("cargo build") && !l.starts_with('#'))
        .collect();

    assert!(
        !build_lines.is_empty(),
        "no `cargo build` command lines found in cross-compile.yml — did the workflow \
         move or change shape? This guard (the 0.2.81 telemetry blackout) must be \
         updated so it keeps protecting the freenet/fdev build split."
    );

    let mut freenet_invocations = 0usize;
    let mut fdev_invocations = 0usize;
    for line in &build_lines {
        let has_freenet = line.contains("-p freenet");
        let has_fdev = line.contains("-p fdev");

        assert!(
            !(has_freenet && has_fdev),
            "cross-compile.yml builds freenet and fdev in ONE cargo invocation:\n  {line}\n\
             A combined `-p freenet -p fdev` build unifies fdev's `freenet/testing` feature \
             onto the SHIPPED freenet binary (the 0.2.81 telemetry blackout). Build freenet \
             first and alone, then fdev separately."
        );
        assert!(
            has_freenet || has_fdev,
            "cross-compile.yml has a `cargo build` that selects neither `-p freenet` nor \
             `-p fdev`:\n  {line}\n\
             A bare / whole-workspace build compiles freenet TOGETHER with fdev, unifying \
             fdev's `freenet/testing` onto the shipped freenet binary (the 0.2.81 telemetry \
             blackout). Always build the shipped binaries with an explicit `-p freenet` \
             (alone) then `-p fdev`."
        );

        if has_freenet {
            freenet_invocations += 1;
        } else {
            fdev_invocations += 1;
        }
    }

    assert!(
        freenet_invocations > 0,
        "cross-compile.yml never builds `freenet` via a dedicated `-p freenet` invocation"
    );
    assert!(
        fdev_invocations > 0,
        "cross-compile.yml never builds `fdev` via a dedicated `-p fdev` invocation"
    );
}

#[test]
fn cross_compile_asserts_no_testing_feature_on_every_target() {
    let yml = cross_compile_yml();
    if let Err(e) = check_no_testing_feature_gates(&yml) {
        panic!("{e}");
    }
}

#[test]
fn cross_compile_no_testing_gate_pin_rejects_removed_or_misordered_checks() {
    let yml = cross_compile_yml();

    // Mutation 1: deleting any single platform check must fail the guard
    // (match trimmed command line verbatim so `target/release/freenet` does
    // not also strip `target/release/freenet.exe`).
    for (job, cmd) in [
        (
            "build-x86_64-linux",
            "scripts/check-no-testing-feature.sh --run target/x86_64-unknown-linux-musl/release/freenet",
        ),
        (
            "build-arm64-linux",
            "scripts/check-no-testing-feature.sh --run target/aarch64-unknown-linux-musl/release/freenet",
        ),
        (
            "build-arm64-macos",
            "scripts/check-no-testing-feature.sh --run target/release/freenet",
        ),
        (
            "build-x86_64-macos",
            "scripts/check-no-testing-feature.sh --static target/x86_64-apple-darwin/release/freenet",
        ),
        (
            "build-x86_64-windows",
            "scripts/check-no-testing-feature.sh --run target/release/freenet.exe",
        ),
        (
            "verify-x86_64-macos",
            "scripts/check-no-testing-feature.sh --run _bin/freenet",
        ),
    ] {
        let inline = format!("run: bash {cmd}");
        let block = format!("bash {cmd}");
        let mutated: String = yml
            .lines()
            .filter(|l| {
                let t = l.trim();
                t != inline && t != block
            })
            .collect::<Vec<_>>()
            .join("\n");
        let err = check_no_testing_feature_gates(&mutated).expect_err(&format!(
            "removing `{cmd}` from `{job}` must fail the guard"
        ));
        assert!(
            err.contains(job) && err.contains("found 0"),
            "unexpected error for `{job}`: {err}"
        );
    }

    // Helper: move the entire step containing `exact_cmd` before or after `anchor_needle`.
    let move_step = |exact_cmd: &str, anchor_needle: &str, place_after: bool| -> String {
        let lines: Vec<&str> = yml.lines().collect();
        let inline = format!("run: bash {exact_cmd}");
        let block = format!("bash {exact_cmd}");
        let hit = lines
            .iter()
            .position(|l| {
                let t = l.trim();
                t == inline || t == block
            })
            .expect("exact gate command line");
        let job_rng = all_jobs(&yml)
            .into_iter()
            .find(|(_, s, e)| hit >= *s && hit < *e)
            .map(|(_, s, e)| (s, e))
            .expect("enclosing job");
        let step_rng = step_range(&yml, job_rng, hit).expect("enclosing step");
        let block_lines: Vec<&str> = lines[step_rng.0..step_rng.1].to_vec();
        let remaining: Vec<&str> = lines
            .iter()
            .enumerate()
            .filter(|(i, _)| *i < step_rng.0 || *i >= step_rng.1)
            .map(|(_, l)| *l)
            .collect();
        let anchor_idx = remaining
            .iter()
            .position(|l| l.contains(anchor_needle))
            .expect("anchor needle");
        let insert_at = if place_after {
            anchor_idx + 1
        } else {
            anchor_idx
        };
        let mut out = Vec::with_capacity(lines.len());
        out.extend_from_slice(&remaining[..insert_at]);
        out.extend_from_slice(&block_lines);
        out.extend_from_slice(&remaining[insert_at..]);
        out.join("\n")
    };

    // Mutation 2: moving the x86_64 Linux check after upload-artifact must fail.
    let moved_linux = move_step(
        "scripts/check-no-testing-feature.sh --run target/x86_64-unknown-linux-musl/release/freenet",
        "name: binaries-x86_64-linux-fdev",
        true,
    );
    let err = check_no_testing_feature_gates(&moved_linux)
        .expect_err("check after upload-artifact must fail");
    assert!(err.contains("AFTER upload-artifact"), "{err}");

    // Mutation 3: moving the x86_64 Linux check BEFORE cargo build must fail.
    let before_build = move_step(
        "scripts/check-no-testing-feature.sh --run target/x86_64-unknown-linux-musl/release/freenet",
        "- name: Compile for x86_64-unknown-linux-musl",
        false,
    );
    let err = check_no_testing_feature_gates(&before_build)
        .expect_err("check before cargo build must fail");
    assert!(err.contains("BEFORE cargo build"), "{err}");

    // Mutation 4: moving the arm64 macOS check BEFORE ad-hoc codesign must fail.
    let moved_macos = move_step(
        "scripts/check-no-testing-feature.sh --run target/release/freenet",
        "- name: Ad-hoc sign binaries",
        false,
    );
    let err = check_no_testing_feature_gates(&moved_macos)
        .expect_err("arm64 macOS check before codesign must fail");
    assert!(err.contains("BEFORE ad-hoc codesign"), "{err}");

    // Mutation 5: moving the Windows check AFTER azure/login must fail.
    let moved_windows = move_step(
        "scripts/check-no-testing-feature.sh --run target/release/freenet.exe",
        "subscription-id: ${{ secrets.AZURE_SUBSCRIPTION_ID }}",
        true,
    );
    let err = check_no_testing_feature_gates(&moved_windows)
        .expect_err("Windows check after azure/login must fail");
    assert!(err.contains("AFTER azure/login"), "{err}");

    // Mutation 6: moving verify-x86_64-macos check BEFORE download-artifact must fail.
    let moved_intel = move_step(
        "scripts/check-no-testing-feature.sh --run _bin/freenet",
        "- name: Download x86_64 macOS freenet binary",
        false,
    );
    let err = check_no_testing_feature_gates(&moved_intel)
        .expect_err("verify-x86_64-macos check before download-artifact must fail");
    assert!(err.contains("AFTER download-artifact"), "{err}");

    // Mutation 7: step-level `continue-on-error: true` must fail.
    let coe_mutated = yml.replacen(
        "run: bash scripts/check-no-testing-feature.sh --run target/x86_64-unknown-linux-musl/release/freenet",
        "continue-on-error: true\n        run: bash scripts/check-no-testing-feature.sh --run target/x86_64-unknown-linux-musl/release/freenet",
        1,
    );
    let err = check_no_testing_feature_gates(&coe_mutated)
        .expect_err("step-level continue-on-error: true must fail");
    assert!(err.contains("continue-on-error:"), "{err}");

    // Mutation 8: job-level `continue-on-error: true` must fail.
    let job_coe_mutated = yml.replacen(
        "  build-x86_64-macos:\n",
        "  build-x86_64-macos:\n    continue-on-error: true\n",
        1,
    );
    let err = check_no_testing_feature_gates(&job_coe_mutated)
        .expect_err("job-level continue-on-error: true must fail");
    assert!(err.contains("job-level `continue-on-error:`"), "{err}");

    // Mutation 9: adding `if: false` to a gate step must fail.
    let if_mutated = yml.replacen(
        "run: bash scripts/check-no-testing-feature.sh --static target/x86_64-apple-darwin/release/freenet",
        "if: false\n        run: bash scripts/check-no-testing-feature.sh --static target/x86_64-apple-darwin/release/freenet",
        1,
    );
    let err = check_no_testing_feature_gates(&if_mutated).expect_err("if: false must fail");
    assert!(err.contains("gated by `if:`"), "{err}");

    // Mutation 10: appending `|| true` or `; true` to a gate command must fail.
    for suffix in [" || true", "; true"] {
        let neutered = yml.replacen(
            "run: bash scripts/check-no-testing-feature.sh --run target/aarch64-unknown-linux-musl/release/freenet",
            &format!(
                "run: bash scripts/check-no-testing-feature.sh --run target/aarch64-unknown-linux-musl/release/freenet{suffix}"
            ),
            1,
        );
        let err = check_no_testing_feature_gates(&neutered)
            .expect_err(&format!("`{suffix}` neutering must fail"));
        assert!(err.contains("found 0"), "{err}");
    }

    // Mutation 11: dropping `shell: bash` from the Windows gate step must fail.
    let no_shell_mutated = yml.replacen(
        "      - name: Assert freenet binary was built without the testing feature\n        shell: bash\n        run: bash scripts/check-no-testing-feature.sh --run target/release/freenet.exe",
        "      - name: Assert freenet binary was built without the testing feature\n        run: bash scripts/check-no-testing-feature.sh --run target/release/freenet.exe",
        1,
    );
    let err = check_no_testing_feature_gates(&no_shell_mutated)
        .expect_err("dropping `shell: bash` on Windows must fail");
    assert!(err.contains("shell: bash"), "{err}");

    // Mutation 12: adding an uncovered build job running `cargo build --release -p freenet` must fail.
    let extra_job = format!(
        "{yml}\n  build-riscv64-linux:\n    runs-on: ubuntu-24.04\n    steps:\n      - name: Compile\n        run: cargo build --release -p freenet;\n"
    );
    let err = check_no_testing_feature_gates(&extra_job)
        .expect_err("uncovered job building `-p freenet` must fail");
    assert!(err.contains("build-riscv64-linux"), "{err}");
}

/// Locate a usable `bash` binary for executing `scripts/check-no-testing-feature.sh`.
/// On Windows, avoid WSL `C:\Windows\System32\bash.exe` (which cannot run Windows
/// drive-letter paths or call `cygpath`) by preferring Git Bash explicitly.
fn find_bash_for_script() -> Option<PathBuf> {
    #[cfg(unix)]
    {
        Some(PathBuf::from("bash"))
    }
    #[cfg(windows)]
    {
        for candidate in [
            r"C:\Program Files\Git\bin\bash.exe",
            r"C:\Program Files\Git\usr\bin\bash.exe",
        ] {
            let p = PathBuf::from(candidate);
            if p.is_file() {
                return Some(p);
            }
        }
        None
    }
}

#[test]
fn real_freenet_binary_build_info_and_checker_match_compiled_testing_feature() {
    let freenet_bin = env!("CARGO_BIN_EXE_freenet");
    let script = workspace_root().join("scripts/check-no-testing-feature.sh");

    // 1. Direct `freenet build-info` invocation (cross-platform).
    let info = Command::new(freenet_bin)
        .arg("build-info")
        .output()
        .expect("failed to execute freenet build-info");
    assert!(
        info.status.success(),
        "freenet build-info failed (status {:?}): stderr={}",
        info.status,
        String::from_utf8_lossy(&info.stderr)
    );
    let stdout = String::from_utf8(info.stdout).expect("build-info stdout must be valid UTF-8");
    let expected_testing_line = if cfg!(feature = "testing") {
        "testing=true"
    } else {
        "testing=false"
    };
    let expected_marker_line = if cfg!(feature = "testing") {
        "marker=FREENET_BUILD_FEATURE_TESTING=enabled"
    } else {
        "marker=FREENET_BUILD_FEATURE_TESTING=disabled"
    };
    assert!(
        stdout.lines().any(|l| l == expected_testing_line),
        "expected `{expected_testing_line}` in build-info output:\n{stdout}"
    );
    assert!(
        stdout.lines().any(|l| l == expected_marker_line),
        "expected `{expected_marker_line}` in build-info output:\n{stdout}"
    );

    // 2. Run the release-CI checker script in BOTH `--run` and `--static` modes
    //    against this real binary. When compiled with `--features testing` (as
    //    in PR CI's `Unit & Integration` job), this is the real negative test
    //    proving the gate fails with exit code 1 (and without dual-marker
    //    leakage) on a testing-enabled binary. When compiled without `testing`,
    //    this proves both modes pass.
    let Some(bash_bin) = find_bash_for_script() else {
        // Only possible on a local Windows machine without Git Bash installed;
        // Linux/macOS always return Some("bash"), and Windows CI runs Git Bash
        // directly in `windows_unit` and `build-x86_64-windows`.
        return;
    };

    for mode in ["--run", "--static"] {
        let out = Command::new(&bash_bin)
            .arg(&script)
            .arg(mode)
            .arg(freenet_bin)
            .output()
            .unwrap_or_else(|e| panic!("failed to run check-no-testing-feature.sh {mode}: {e}"));
        let combined = format!(
            "stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        if cfg!(feature = "testing") {
            assert_eq!(
                out.status.code(),
                Some(1),
                "negative test FAILED: check-no-testing-feature.sh {mode} exited {:?} \
                 (expected Some(1)) on a `testing`-enabled freenet binary!\n{combined}",
                out.status.code()
            );
            assert!(
                combined.contains("FREENET_BUILD_FEATURE_TESTING=enabled"),
                "expected failure diagnostic to mention enabled marker ({mode}):\n{combined}"
            );
            assert!(
                !combined.contains("both markers compiled in"),
                "testing-enabled binary unexpectedly contained both markers ({mode}):\n{combined}"
            );
        } else {
            assert!(
                out.status.success(),
                "positive test FAILED: check-no-testing-feature.sh {mode} rejected a \
                 clean freenet binary!\n{combined}"
            );
        }
    }
}
