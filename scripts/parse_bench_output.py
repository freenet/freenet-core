#!/usr/bin/env python3
"""
Parse Criterion benchmark output and generate structured reports.

This script extracts benchmark results from Criterion's text output and produces:
1. Markdown summary for GitHub Actions
2. JSON output for programmatic processing
3. Clear regression/improvement identification

Usage:
    python3 scripts/parse_bench_output.py bench_output.txt
"""

import re
import sys
import json
from dataclasses import dataclass, asdict
from typing import List, Optional
from enum import Enum


# ANSI escape code pattern for stripping color codes from terminal output
ANSI_ESCAPE_PATTERN = re.compile(r'\x1b\[[0-9;]*m')


def strip_ansi_codes(text: str) -> str:
    """Remove ANSI escape codes from text.

    Terminal output often contains color codes like \x1b[1m\x1b[94m that
    render incorrectly in markdown. This strips them for clean output.
    """
    return ANSI_ESCAPE_PATTERN.sub('', text)


def normalize_minus(text: str) -> str:
    """Replace the Unicode minus (U+2212) that Criterion prints with '-'.

    float() rejects U+2212.
    """
    return text.replace('\u2212', '-')


class ChangeType(Enum):
    REGRESSION = "regression"
    IMPROVEMENT = "improvement"
    NO_CHANGE = "no_change"
    NEW_BENCHMARK = "new"


# Threshold for "severe" regression that should fail nightly builds
# Only applies to throughput benchmarks (cold_start, warm_connection, rtt_scenarios)
SEVERE_REGRESSION_THRESHOLD = 25.0  # percent

# Benchmark name patterns that are throughput-critical
# These are the benchmarks that should fail nightly if severely regressed
THROUGHPUT_BENCHMARK_PATTERNS = [
    "cold_start",
    "warm_connection",
    "rtt_scenarios",
    "sustained_throughput",
    "large_file",
]


def is_throughput_benchmark(name: str) -> bool:
    """Check if a benchmark is throughput-critical."""
    name_lower = name.lower()
    return any(pattern in name_lower for pattern in THROUGHPUT_BENCHMARK_PATTERNS)


def parse_change_percent(change_str: Optional[str]) -> Optional[float]:
    """Parse change percentage string to float. Returns None if unparseable."""
    if not change_str:
        return None
    try:
        # Remove % and +, keep a minus sign, parse as float
        cleaned = change_str.strip().replace('%', '').replace('+', '')
        return float(cleaned)
    except ValueError:
        return None


@dataclass
class BenchmarkResult:
    name: str
    time_estimate: str  # e.g., "1.234 µs"
    change_percent: Optional[str]  # e.g., "+5.23%"
    change_type: ChangeType
    confidence: Optional[str]  # e.g., "p = 0.00 < 0.01"
    throughput: Optional[str] = None

    def is_severe_regression(self) -> bool:
        """Check if this is a severe regression on a throughput benchmark."""
        if self.change_type != ChangeType.REGRESSION:
            return False
        if not is_throughput_benchmark(self.name):
            return False
        change = parse_change_percent(self.change_percent)
        if change is None:
            return False
        # Regression means time increased, so positive change is bad
        return change > SEVERE_REGRESSION_THRESHOLD


def parse_criterion_output(output: str) -> List[BenchmarkResult]:
    """Parse Criterion benchmark output into structured results."""
    results = []
    lines = output.split('\n')

    i = 0
    while i < len(lines):
        line = lines[i]

        # Criterion outputs benchmark name on one line, then indented "time:" on next line
        # Example:
        # allocation_ci/packet_allocation
        #                         time:   [142.35 ns 143.12 ns 143.94 ns]
        #
        # OR sometimes on same line:
        # level0/crypto/encrypt  time:   [773.86 ns 775.44 ns 777.14 ns]

        # Try to match time line (could have name on same line or be indented)
        time_match = re.search(r'time:\s+\[(.+?)\]', line)
        if time_match:
            # Parse time values - format is "142.35 ns 143.12 ns 143.94 ns"
            # We want the middle value with its unit, e.g., "143.12 ns"
            time_content = time_match.group(1).strip()
            time_parts = time_content.split()
            # Parts are: [value, unit, value, unit, value, unit]
            # Middle value is at index 2-3
            if len(time_parts) >= 4:
                time_estimate = f"{time_parts[2]} {time_parts[3]}"
            elif len(time_parts) >= 2:
                time_estimate = f"{time_parts[0]} {time_parts[1]}"
            else:
                time_estimate = time_content

            # Try to extract benchmark name from this line first
            bench_name = line.split('time:')[0].strip()

            # If name is empty (indented line), look at previous line
            if not bench_name and i > 0:
                prev_line = lines[i - 1].strip()
                # Skip empty lines, metadata lines, and criterion output lines
                skip_prefixes = (
                    'Gnuplot', 'Running', 'Found', 'Benchmarking',
                    'change:', 'thrpt:', 'time:', 'Performance has',
                    'No change', 'Warning'
                )
                if prev_line and not any(prev_line.startswith(p) for p in skip_prefixes):
                    bench_name = prev_line

            # Skip if we still don't have a valid benchmark name
            # Valid names should contain '/' (group/benchmark format)
            if not bench_name or '/' not in bench_name:
                i += 1
                continue

            # Look ahead for throughput, change and verdict. Without a throughput,
            # Criterion prints the change on one line:
            #         time:   [2.0816 ns 2.0923 ns 2.1078 ns]
            #         change: [-69.201% -68.830% -68.457%] (p = 0.00 < 0.01)
            #         Performance has improved.
            # With one, it prints a block that has its own time: and thrpt: lines:
            #         time:   [2.8548 ms 3.0126 ms 3.1396 ms]
            #         thrpt:  [4.9768 MiB/s 5.1865 MiB/s 5.4732 MiB/s]
            #  change:
            #         time:   [+27.754% +36.724% +46.891%] (p = 0.00 < 0.05)
            #         thrpt:  [-31.922% -26.860% -21.724%]
            #         Performance has regressed.
            change_percent = None
            change_type = ChangeType.NEW_BENCHMARK  # until a change line shows a baseline
            confidence = None
            throughput = None
            in_change_block = False

            for next_line in lines[i + 1:]:
                if next_line.startswith('Benchmarking '):
                    break
                if next_line.strip() == 'change:':
                    in_change_block = True
                    continue
                # Outside a change block, a time: line is the next benchmark's
                if 'time:' in next_line and not in_change_block:
                    break

                thrpt_match = re.search(r'thrpt:\s+\[(.+?)\]', next_line)
                if thrpt_match and not in_change_block:
                    # [low, unit, estimate, unit, high, unit]
                    throughput = ' '.join(thrpt_match.group(1).split()[2:4])

                label = 'time' if in_change_block else 'change'
                change_match = re.search(label + r':\s+\[(.+?)\]\s*(\(p\s*=\s*.+?\))?', next_line)
                if change_match:
                    # [low, estimate, high]
                    change_percent = change_match.group(1).split()[1]
                    change_type = ChangeType.NO_CHANGE  # unless the verdict says otherwise
                    if change_match.group(2):
                        confidence = change_match.group(2).strip('()')

                # The verdict is the last line we need
                if 'Performance has regressed' in next_line:
                    change_type = ChangeType.REGRESSION
                    break
                if 'Performance has improved' in next_line:
                    change_type = ChangeType.IMPROVEMENT
                    break
                if ('No change in performance detected' in next_line
                        or 'Change within noise threshold' in next_line):
                    break

            results.append(BenchmarkResult(
                name=bench_name,
                time_estimate=time_estimate,
                change_percent=change_percent,
                change_type=change_type,
                confidence=confidence,
                throughput=throughput
            ))

        i += 1

    return results


def parse_dropped_benchmarks(output: str) -> List[str]:
    """List the benchmarks that Criterion ran but printed no result for."""
    return re.findall(r'At least one measurement of benchmark (.+?) took zero time', output)


def format_markdown_summary(results: List[BenchmarkResult], dropped: List[str]) -> str:
    """Generate a markdown summary suitable for GitHub Actions."""
    regressions = [r for r in results if r.change_type == ChangeType.REGRESSION]
    severe_regressions = [r for r in results if r.is_severe_regression()]
    improvements = [r for r in results if r.change_type == ChangeType.IMPROVEMENT]
    no_change = [r for r in results if r.change_type == ChangeType.NO_CHANGE]
    new = [r for r in results if r.change_type == ChangeType.NEW_BENCHMARK]

    md = []

    # Summary stats
    md.append("## Benchmark Results Summary\n")
    md.append(f"- **Total benchmarks**: {len(results)}")
    if severe_regressions:
        md.append(f"- **Severe regressions (>{SEVERE_REGRESSION_THRESHOLD}%)**: {len(severe_regressions)} 🚨")
    md.append(f"- **Regressions**: {len(regressions)} ⚠️" if regressions else "- **Regressions**: 0 ✅")
    md.append(f"- **Improvements**: {len(improvements)} 🚀" if improvements else "- **Improvements**: 0")
    md.append(f"- **No significant change**: {len(no_change)}")
    if new:
        md.append(f"- **New (no baseline to compare with)**: {len(new)}")
    if dropped:
        md.append(f"- **No result**: {len(dropped)} ⚠️")
    md.append("")

    if dropped:
        md.append("### ⚠️ Benchmarks Without a Result")
        md.append("")
        md.append("Criterion dropped these because a sample took zero time per iteration:")
        md.append("")
        for name in dropped:
            md.append(f"- `{name}`")
        md.append("")

    # Severe regressions (these fail nightly)
    if severe_regressions:
        md.append(f"### 🚨 Severe Throughput Regressions (>{SEVERE_REGRESSION_THRESHOLD}%)")
        md.append("")
        md.append("| Benchmark | Time | Change | Confidence |")
        md.append("|-----------|------|--------|------------|")
        for r in sorted(severe_regressions, key=lambda x: parse_change_percent(x.change_percent) or 0, reverse=True):
            conf = r.confidence or "N/A"
            change = r.change_percent or "N/A"
            md.append(f"| `{r.name}` | {r.time_estimate} | **{change}** | {conf} |")
        md.append("")

    # Other regressions
    other_regressions = [r for r in regressions if not r.is_severe_regression()]
    if other_regressions:
        md.append("### ⚠️ Other Performance Regressions")
        md.append("")
        md.append("| Benchmark | Time | Change | Confidence |")
        md.append("|-----------|------|--------|------------|")
        for r in sorted(other_regressions, key=lambda x: parse_change_percent(x.change_percent) or 0, reverse=True):
            conf = r.confidence or "N/A"
            change = r.change_percent or "N/A"
            md.append(f"| `{r.name}` | {r.time_estimate} | **{change}** | {conf} |")
        md.append("")

    # Detailed improvements
    if improvements:
        md.append("### 🚀 Performance Improvements")
        md.append("")
        md.append("| Benchmark | Time | Change | Confidence |")
        md.append("|-----------|------|--------|------------|")
        for r in sorted(improvements, key=lambda x: parse_change_percent(x.change_percent) or 0):
            conf = r.confidence or "N/A"
            change = r.change_percent or "N/A"
            md.append(f"| `{r.name}` | {r.time_estimate} | **{change}** | {conf} |")
        md.append("")

    # Note about interpretation
    if regressions or improvements:
        md.append("---")
        md.append("**Note**: These results compare against the most recent baseline from the `main` branch.")
        md.append("Regressions may be false positives if:")
        md.append("- Recent PRs improved performance on main but this PR doesn't include those changes yet")
        md.append("- GitHub-hosted runner had different CPU contention")
        md.append("- The baseline is from an older commit (check the cache restore log)")

    return '\n'.join(md)


def format_pr_comment(results: List[BenchmarkResult]) -> str:
    """Generate a concise PR comment."""
    regressions = [r for r in results if r.change_type == ChangeType.REGRESSION]

    if not regressions:
        return None

    lines = [
        "## ⚠️ Performance Benchmark Regressions Detected",
        "",
        f"Found {len(regressions)} benchmark(s) with performance regressions:",
        ""
    ]

    # Show top 10 worst regressions
    sorted_regressions = sorted(
        regressions,
        key=lambda x: parse_change_percent(x.change_percent) or 0,
        reverse=True
    )[:10]

    for r in sorted_regressions:
        change = r.change_percent or "unknown"
        lines.append(f"- **`{r.name}`**: {change}")

    if len(regressions) > 10:
        lines.append(f"- ... and {len(regressions) - 10} more (see workflow summary)")

    lines.extend([
        "",
        "### ⚠️ Important: This may be a false positive!",
        "",
        "**Common causes of false positives:**",
        "1. **Stale baseline**: If recent PRs improved performance on `main`, this PR (which doesn't include those changes) will show as \"regressed\" when compared to the new baseline",
        "2. **GitHub runner variance**: Benchmarks run on shared `ubuntu-latest` runners with variable CPU contention",
        "3. **Old baseline**: The baseline might be from an older `main` commit if the cache restore used `restore-keys` fallback",
        "",
        "**To verify if this is a real regression:**",
        "1. Check if recent commits on `main` touched transport or benchmark code",
        "2. Merge `main` into your branch and re-run benchmarks",
        "3. Review the baseline age under \"Baseline Information\" in the workflow summary",
        "",
        "> This is informational only and does not block the PR."
    ])

    return '\n'.join(lines)


def main():
    if len(sys.argv) < 2:
        print("Usage: python3 scripts/parse_bench_output.py <bench_output.txt>", file=sys.stderr)
        sys.exit(1)

    input_file = sys.argv[1]

    try:
        with open(input_file, 'r') as f:
            output = f.read()
    except FileNotFoundError:
        print(f"Error: File '{input_file}' not found", file=sys.stderr)
        sys.exit(1)

    # Strip ANSI escape codes from terminal output
    # This ensures clean markdown even when cargo outputs colored warnings
    output = normalize_minus(strip_ansi_codes(output))

    results = parse_criterion_output(output)
    dropped = parse_dropped_benchmarks(output)

    if not results and not dropped:
        print("Warning: No benchmark results found in input", file=sys.stderr)
        sys.exit(0)

    # Analyze regressions
    has_regressions = any(r.change_type == ChangeType.REGRESSION for r in results)
    severe_regressions = [r for r in results if r.is_severe_regression()]
    has_severe_regressions = len(severe_regressions) > 0

    # Write JSON output
    json_output = {
        'results': [{**asdict(r), 'change_type': r.change_type.value} for r in results],
        'dropped': dropped,
        'summary': {
            'total': len(results),
            'regressions': len([r for r in results if r.change_type == ChangeType.REGRESSION]),
            'severe_regressions': len(severe_regressions),
            'improvements': len([r for r in results if r.change_type == ChangeType.IMPROVEMENT]),
            'no_change': len([r for r in results if r.change_type == ChangeType.NO_CHANGE]),
            'new': len([r for r in results if r.change_type == ChangeType.NEW_BENCHMARK]),
            'dropped': len(dropped),
            'severe_regression_threshold': SEVERE_REGRESSION_THRESHOLD,
        }
    }

    with open('bench_results.json', 'w') as f:
        json.dump(json_output, f, indent=2)

    # Write markdown summary
    with open('bench_summary.md', 'w') as f:
        f.write(format_markdown_summary(results, dropped))

    # Write PR comment if there are regressions
    pr_comment = format_pr_comment(results)
    if pr_comment:
        with open('bench_pr_comment.md', 'w') as f:
            f.write(pr_comment)

    # Print summary to stdout
    print(format_markdown_summary(results, dropped))

    # Exit codes:
    # 0 = no regressions
    # 1 = regressions detected (informational)
    # 2 = severe regressions detected (should fail nightly)
    if has_severe_regressions:
        print(f"\n🚨 SEVERE REGRESSIONS DETECTED: {len(severe_regressions)} throughput benchmark(s) regressed >{SEVERE_REGRESSION_THRESHOLD}%", file=sys.stderr)
        for r in severe_regressions:
            print(f"  - {r.name}: {r.change_percent}", file=sys.stderr)
        sys.exit(2)
    elif has_regressions:
        sys.exit(1)
    else:
        sys.exit(0)


if __name__ == '__main__':
    main()
