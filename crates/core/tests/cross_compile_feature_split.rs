//! Recurrence guard for the freenet/fdev build split and the release-CI
//! no-`testing`-feature assertions in `.github/workflows/cross-compile.yml`.
//!
//! Context (PR #4605 / the 0.2.81 telemetry blackout / issue #6748): `fdev`
//! depends on `freenet` with `features = ["testing"]`. If the cross-compile
//! workflow compiles `freenet` and `fdev` in the SAME `cargo build` invocation
//! — either explicitly (`-p freenet -p fdev`) or implicitly (a bare `cargo
//! build` that compiles the whole workspace, the original macOS/Windows form) —
//! Cargo resolver-v2 feature unification turns the `testing` feature ON for the
//! SHIPPED `freenet` binary.
//!
//! This test file pins three layers of defense:
//! 1. Every `cargo build` in `cross-compile.yml` compiles `freenet` and `fdev`
//!    separately.
//! 2. Every platform build job in `cross-compile.yml` (plus the native Intel
//!    `verify-x86_64-macos` job) runs `scripts/check-no-testing-feature.sh`
//!    against its `freenet` binary before uploading (and before Azure signing on
//!    Windows; after ad-hoc codesign on arm64 macOS), with mutation tests
//!    proving each workflow pin fails when violated.
//! 3. Against the real compiled `freenet` binary (`CARGO_BIN_EXE_freenet`),
//!    `freenet build-info` and `scripts/check-no-testing-feature.sh` (`--run`
//!    and `--static`) pass when compiled without `testing` and FAIL when
//!    compiled with `testing` (the negative test executed on every PR by
//!    `Unit & Integration` CI, which compiles with `--features ...,testing,...`).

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
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("failed to read {path:?}: {e}"))
}

/// Line range `[start, end)` of a top-level job block (jobs sit at indent 2).
fn job_range(yml: &str, job: &str) -> Result<(usize, usize), String> {
    let lines: Vec<&str> = yml.lines().collect();
    let header = format!("  {job}:");
    let start = lines
        .iter()
        .position(|l| *l == header)
        .ok_or_else(|| format!("job `{job}` not found in cross-compile.yml"))?;

    let end = lines
        .iter()
        .enumerate()
        .skip(start + 1)
        .find(|(_, l)| {
            l.starts_with("  ")
                && !l.starts_with("   ")
                && l.trim_end().ends_with(':')
                && !l.trim_start().starts_with('#')
        })
        .map(|(i, _)| i)
        .unwrap_or(lines.len());

    Ok((start, end))
}

fn non_comment_hits(yml: &str, range: (usize, usize), needle: &str) -> Vec<usize> {
    let lines: Vec<&str> = yml.lines().collect();
    (range.0..range.1)
        .filter(|i| lines[*i].contains(needle) && !lines[*i].trim_start().starts_with('#'))
        .collect()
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

    for (job, expected_cmd) in build_jobs {
        let range = job_range(yml, job)?;
        let check_hits = non_comment_hits(yml, range, expected_cmd);
        if check_hits.len() != 1 {
            return Err(format!(
                "job `{job}` must run `{expected_cmd}` once (found {} hits)",
                check_hits.len()
            ));
        }
        let check_line = check_hits[0];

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
    // the cross-compiled x86_64 macOS artifact.
    let intel_range = job_range(yml, "verify-x86_64-macos")?;
    let intel_hits = non_comment_hits(
        yml,
        intel_range,
        "scripts/check-no-testing-feature.sh --run _bin/freenet",
    );
    if intel_hits.len() != 1 {
        return Err(format!(
            "job `verify-x86_64-macos` must run `scripts/check-no-testing-feature.sh --run _bin/freenet` once (found {})",
            intel_hits.len()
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

    // Mutation 1: deleting any single platform check must fail the guard.
    for needle in [
        "scripts/check-no-testing-feature.sh --run target/x86_64-unknown-linux-musl/release/freenet",
        "scripts/check-no-testing-feature.sh --run target/aarch64-unknown-linux-musl/release/freenet",
        "scripts/check-no-testing-feature.sh --run target/release/freenet",
        "scripts/check-no-testing-feature.sh --static target/x86_64-apple-darwin/release/freenet",
        "scripts/check-no-testing-feature.sh --run target/release/freenet.exe",
        "scripts/check-no-testing-feature.sh --run _bin/freenet",
    ] {
        let mutated: String = yml
            .lines()
            .filter(|l| !l.contains(needle))
            .collect::<Vec<_>>()
            .join("\n");
        let err = check_no_testing_feature_gates(&mutated)
            .expect_err(&format!("removing `{needle}` must fail the guard"));
        assert!(
            err.contains("found 0"),
            "unexpected error for `{needle}`: {err}"
        );
    }

    // Mutation 2: moving the x86_64 Linux check after upload-artifact must fail.
    let linux_needle = "scripts/check-no-testing-feature.sh --run target/x86_64-unknown-linux-musl/release/freenet";
    let lines: Vec<&str> = yml.lines().collect();
    let check_idx = lines
        .iter()
        .position(|l| l.contains(linux_needle))
        .expect("x86_64 linux check line");
    let upload_idx = lines
        .iter()
        .position(|l| l.contains("name: binaries-x86_64-linux-fdev"))
        .expect("x86_64 linux upload line");
    let mut moved: Vec<&str> = Vec::with_capacity(lines.len());
    for (i, line) in lines.iter().enumerate() {
        if i == check_idx {
            continue;
        }
        moved.push(line);
        if i == upload_idx {
            moved.push(lines[check_idx]);
        }
    }
    let err = check_no_testing_feature_gates(&moved.join("\n"))
        .expect_err("check after upload-artifact must fail");
    assert!(err.contains("AFTER upload-artifact"), "{err}");
}

#[test]
fn real_freenet_binary_build_info_and_checker_match_compiled_testing_feature() {
    let freenet_bin = env!("CARGO_BIN_EXE_freenet");
    let script = workspace_root().join("scripts/check-no-testing-feature.sh");

    // 1. Direct `freenet build-info` invocation.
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
    //    proving the gate fails on a testing-enabled binary. When compiled
    //    without `testing`, this proves both modes pass.
    for mode in ["--run", "--static"] {
        let out = Command::new("bash")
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
            assert!(
                !out.status.success(),
                "negative test FAILED: check-no-testing-feature.sh {mode} passed on a \
                 `testing`-enabled freenet binary!\n{combined}"
            );
            assert!(
                combined.contains("FREENET_BUILD_FEATURE_TESTING=enabled"),
                "expected failure diagnostic to mention enabled marker ({mode}):\n{combined}"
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
