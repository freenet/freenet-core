# CI Benchmark Guide

**For local benchmarking methodology, see [methodology.md](methodology.md)**

## Overview

This guide explains how to interpret CI benchmark results and handle regression warnings. The CI system runs a subset of benchmarks (`transport_ci`) on PRs that touch transport code.

## What We Measure

### Benchmark Suites

The `transport_ci` benchmark suite includes:

1. **cold_throughput_ci** (20% noise threshold)
   - Connect, then transfer 16 KB

2. **warm_throughput_ci** (20% noise threshold)
   - Connect, send three 1000-byte warm-up messages, then transfer 16 KB (only the 16 KB transfer is timed)

3. **connection_setup_ci** (15% noise threshold)
   - Connection establishment

4. **streaming_buffer_ci** (3% noise threshold)
   - Sequential insert
   - Assembly
   - First fragment latency

All four report wall-clock time. The first three run mock peers in memory with no simulated network delay, so they measure the cost of the transport code, not of a network.

The allocation, `level0` and `level1` micro-benchmarks are in `transport_extended`, which has its own workflow (`benchmarks-extended.yml`).

### Noise Thresholds

Different benchmarks have different expected variance:
- **3%**: CPU-only operations (the lock-free streaming buffer)
- **15-20%**: Full transport pipeline with mock I/O

**For running benchmarks locally, see [methodology.md](methodology.md).**

## Interpreting CI Results

### Baseline Comparison

The CI system compares your PR against a baseline from the `main` branch:

1. **Exact match**: Your PR is based on the latest main commit that ran benchmarks
2. **Restored from fallback**: Your PR uses an older baseline from main

**Critical**: If you see "Restored from fallback", check the baseline age in the workflow summary. Recent PRs may have improved performance on main, making your PR appear "regressed" even though you didn't change anything.

### False Positives

Common causes of false benchmark regressions:

#### 1. **Stale Baseline**
- **Symptom**: PR shows regression but you didn't touch performance-critical code
- **Cause**: Recent commits on main improved performance; your PR doesn't have those improvements yet
- **Fix**: Merge or rebase your PR with the latest main and re-run benchmarks

#### 2. **GitHub Runner Variance**
- **Symptom**: Benchmarks run on same commit show different results
- **Cause**: GitHub-hosted runners (`ubuntu-latest`) have variable CPU contention
- **Note**: We use `ubuntu-latest` because the self-hosted runner needs updates (missing liblzma-dev)
- **Mitigation**: Noise thresholds are set conservatively; significance level is 0.01-0.05

#### 3. **Async Runtime Variance**
- **Symptom**: Throughput or connection setup benchmarks show small regressions (~5%)
- **Cause**: Tokio scheduling variance on shared hardware
- **Mitigation**: These benchmarks have higher noise thresholds (15-20%)

### Verifying Real Regressions

If you suspect a real regression:

1. **Check baseline age**: Look at "Baseline Information" in the workflow summary
2. **Merge main**: Bring your branch up-to-date with main
3. **Run locally**: Use `cargo bench --bench transport_ci --features bench` to establish a local baseline and verify
4. **Profile**: Use `cargo flamegraph` or `perf` to identify hotspots

## Benchmark Results Format

The CI system generates three files (available in workflow artifacts):

### 1. `bench_results.json`
Structured JSON output for programmatic analysis:
```json
{
  "results": [
    {
      "name": "level0/crypto/encrypt/aes128gcm/64",
      "time_estimate": "775.44 ns",
      "change_percent": "+2.34%",
      "change_type": "regression",
      "confidence": "p = 0.00 < 0.01",
      "throughput": "82.5 MiB/s"
    }
  ],
  "summary": {
    "total": 42,
    "regressions": 3,
    "severe_regressions": 0,
    "improvements": 2,
    "no_change": 37,
    "new": 0,
    "dropped": 1,
    "severe_regression_threshold": 25.0
  },
  "dropped": ["transport/connection/establish"]
}
```

`dropped` lists benchmarks that Criterion ran but gave no result for, because a sample took zero time per iteration.

### 2. `bench_summary.md`
Markdown summary with tables of regressions and improvements

### 3. `bench_pr_comment.md`
PR comment text, written only if there are regressions. `benchmarks.yml` posts it on the PR; it is informational, and noise on shared runners can trigger it. `benchmarks-extended.yml` does not post one, because its micro-benchmarks show regressions on nearly every run: read its step summary instead.

## When Reviewing PRs with Benchmark Warnings

1. **Check baseline age**: Look for "Restored from fallback" warning in workflow summary
2. **Verify changes**: Do the reported regressions relate to changed code?
3. **Consider variance**: Small changes (<5%) on async benchmarks may be noise
4. **Request investigation**: Ask author to merge main and re-run if uncertain

## Troubleshooting CI Benchmark Issues

### "No baseline found" warning

**Cause**: First benchmark run for this main branch commit, or cache evicted

**Impact**: All benchmarks show as "new" with no comparison data

**Action**: Wait for next commit on main to establish baseline

### CI Runner Variance

**Symptom**: Same code shows different results across runs

**Cause**: GitHub-hosted `ubuntu-latest` runners have variable CPU resources

**Impact**: Noise thresholds are set conservatively (3-20%) to account for this

**Action**: Re-run workflow if results seem suspicious; check baseline age

## Implementation Details

### Baseline Storage

- **Location**: GitHub Actions cache with key `criterion-baseline-main-{OS}-{SHA}`
- **Lifetime**: 7 days (GitHub Actions cache eviction policy)
- **Size**: ~50-100 MB (includes Criterion HTML reports)

### Parser Script

The `scripts/parse_bench_output.py` script parses Criterion output and generates structured reports. It:

1. Extracts benchmark names, times, and change percentages
2. Identifies regressions, improvements, and no-change results
3. Generates markdown tables sorted by severity
4. Creates JSON output for automation

### Workflow Triggers

Benchmarks run when:
- Push to `main` branch (if transport/** or benches/** changed)
- Pull request (if transport/** or benches/** changed)
- Manual workflow dispatch (any branch)

## Potential CI Improvements

Future enhancements being considered:

1. **Self-hosted runner**: Migrate from `ubuntu-latest` to self-hosted for consistent hardware
2. **Better baseline strategy**: Use merge-base commit or store baseline history
3. **Baseline age check**: Warn or skip comparison if baseline is >7 days old
4. **Historical tracking**: Store benchmark history for trend analysis
5. **Benchmark dashboard**: Web UI showing performance trends over time
