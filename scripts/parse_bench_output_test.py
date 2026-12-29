#!/usr/bin/env python3
"""Tests for parse_bench_output.py.

The Criterion output below is copied from CI runs of freenet-core.

Run: python3 scripts/parse_bench_output_test.py
"""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "parse_bench_output.py"

# Performance Benchmarks run 52527622546. Benchmarks with a throughput print
# the change as a block, and Criterion drops the last benchmark.
TRANSPORT_CI = """\
Benchmarking slow_start/cold_start/16kb_transfer
Benchmarking slow_start/cold_start/16kb_transfer: Warming up for 3.0000 s
Benchmarking slow_start/cold_start/16kb_transfer: Collecting 10 samples in estimated 5.0182 s (12k iterations)
Benchmarking slow_start/cold_start/16kb_transfer: Analyzing
slow_start/cold_start/16kb_transfer
                        time:   [2.8548 ms 3.0126 ms 3.1396 ms]
                        thrpt:  [4.9768 MiB/s 5.1865 MiB/s 5.4732 MiB/s]
                 change:
                        time:   [+27.754% +36.724% +46.891%] (p = 0.00 < 0.05)
                        thrpt:  [−31.922% −26.860% −21.724%]
                        Performance has regressed.

Benchmarking slow_start/warm_connection/16kb_warm
Benchmarking slow_start/warm_connection/16kb_warm: Warming up for 3.0000 s
Benchmarking slow_start/warm_connection/16kb_warm: Collecting 10 samples in estimated 5.0205 s (9900 iterations)
Benchmarking slow_start/warm_connection/16kb_warm: Analyzing
slow_start/warm_connection/16kb_warm
                        time:   [3.3309 ms 3.4743 ms 3.5920 ms]
                        thrpt:  [4.3499 MiB/s 4.4973 MiB/s 4.6909 MiB/s]
                 change:
                        time:   [+19.862% +27.676% +35.688%] (p = 0.00 < 0.05)
                        thrpt:  [−26.301% −21.677% −16.571%]
                        Change within noise threshold.

Benchmarking transport/connection/establish
Benchmarking transport/connection/establish: Warming up for 3.0000 s
Benchmarking transport/connection/establish: Collecting 10 samples in estimated 5.0096 s (17k iterations)
Benchmarking transport/connection/establish: Analyzing
Criterion.rs ERROR: At least one measurement of benchmark transport/connection/establish took zero time per iteration. This should not be possible. If using iter_custom, please verify that your routine is correctly measured.

"""

# Extended Performance Benchmarks run 52431976840: a block with a regression.
THROUGHPUT_REGRESSED = """\
Benchmarking allocation/packet_data/box/64
Benchmarking allocation/packet_data/box/64: Warming up for 500.00 ms
Benchmarking allocation/packet_data/box/64: Collecting 100 samples in estimated 3.0000 s (302M iterations)
Benchmarking allocation/packet_data/box/64: Analyzing
allocation/packet_data/box/64
                        time:   [9.8429 ns 9.8575 ns 9.8749 ns]
                        thrpt:  [101.27 Melem/s 101.45 Melem/s 101.60 Melem/s]
                 change:
                        time:   [+63.801% +65.071% +66.915%] (p = 0.00 < 0.01)
                        thrpt:  [−40.089% −39.420% −38.950%]
                        Performance has regressed.
Found 22 outliers among 100 measurements (22.00%)
  6 (6.00%) high mild
  16 (16.00%) high severe
"""

# The same run: no throughput, so the change is on one line. Criterion writes
# negative numbers with U+2212, not an ASCII hyphen.
ONE_LINE_IMPROVED = """\
Benchmarking level0/crypto/nonce/counter
Benchmarking level0/crypto/nonce/counter: Warming up for 500.00 ms
Benchmarking level0/crypto/nonce/counter: Collecting 100 samples in estimated 3.0000 s (1.4B iterations)
Benchmarking level0/crypto/nonce/counter: Analyzing
level0/crypto/nonce/counter
                        time:   [2.0816 ns 2.0923 ns 2.1078 ns]
                        change: [−69.201% −68.830% −68.457%] (p = 0.00 < 0.01)
                        Performance has improved.
Found 7 outliers among 100 measurements (7.00%)
  2 (2.00%) low mild
  2 (2.00%) high mild
  3 (3.00%) high severe
"""


class ParseBenchOutputTest(unittest.TestCase):
    def run_parser(self, bench_output):
        """Run the script as the workflows do; return (exit code, json, summary, comment)."""
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / "bench_output.txt").write_text(bench_output, encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, str(SCRIPT), "bench_output.txt"],
                cwd=tmp, capture_output=True, text=True,
            )
            self.assertNotIn("Traceback", proc.stderr)
            self.assertTrue((tmp / "bench_summary.md").exists(), proc.stderr)
            comment = tmp / "bench_pr_comment.md"
            return (
                proc.returncode,
                json.loads((tmp / "bench_results.json").read_text(encoding="utf-8")),
                (tmp / "bench_summary.md").read_text(encoding="utf-8"),
                comment.read_text(encoding="utf-8") if comment.exists() else None,
            )

    def test_change_block_with_throughput_reports_regression(self):
        code, data, _, comment = self.run_parser(TRANSPORT_CI)
        self.assertEqual([r["name"] for r in data["results"]], [
            "slow_start/cold_start/16kb_transfer",
            "slow_start/warm_connection/16kb_warm",
        ])
        cold, warm = data["results"]
        self.assertEqual(cold, {
            "name": "slow_start/cold_start/16kb_transfer",
            "time_estimate": "3.0126 ms",
            "change_percent": "+36.724%",
            "change_type": "regression",
            "confidence": "p = 0.00 < 0.05",
            "throughput": "5.1865 MiB/s",
        })
        # +27.676%, but Criterion called it "within noise threshold".
        self.assertEqual(warm["change_percent"], "+27.676%")
        self.assertEqual(warm["change_type"], "no_change")
        self.assertEqual(data["summary"]["regressions"], 1)
        self.assertEqual(data["summary"]["severe_regressions"], 1)
        self.assertEqual(code, 2)  # cold_start is over the severe threshold
        self.assertIn("**`slow_start/cold_start/16kb_transfer`**: +36.724%", comment)
        self.assertNotIn("warm_connection", comment)

    def test_dropped_benchmark_is_listed(self):
        _, data, summary, _ = self.run_parser(TRANSPORT_CI)
        self.assertEqual(data.get("dropped"), ["transport/connection/establish"])
        self.assertEqual(data["summary"]["dropped"], 1)
        self.assertIn("`transport/connection/establish`", summary)

    def test_report_is_written_when_every_benchmark_was_dropped(self):
        start = TRANSPORT_CI.index("Benchmarking transport/connection/establish")
        code, data, summary, comment = self.run_parser(TRANSPORT_CI[start:])
        self.assertEqual(code, 0)
        self.assertEqual(data["results"], [])
        self.assertIn("`transport/connection/establish`", summary)
        self.assertIsNone(comment)

    def test_one_line_improvement_with_unicode_minus(self):
        code, data, summary, comment = self.run_parser(ONE_LINE_IMPROVED)
        self.assertEqual(code, 0)
        (result,) = data["results"]
        self.assertEqual(result["change_percent"], "-68.830%")
        self.assertEqual(result["change_type"], "improvement")
        self.assertIsNone(result["throughput"])
        self.assertIn("-68.830%", summary)
        self.assertIsNone(comment)

    def test_improvements_are_sorted_largest_first(self):
        smaller = ONE_LINE_IMPROVED.replace("nonce/counter", "nonce/other").replace("68.830", "9.5")
        _, _, summary, _ = self.run_parser(smaller + ONE_LINE_IMPROVED)
        self.assertLess(summary.index("-68.830%"), summary.index("-9.5%"))

    def test_micro_benchmark_regression_is_not_severe(self):
        # +65%, but not one of the throughput benchmarks the nightly gate covers.
        code, data, _, _ = self.run_parser(THROUGHPUT_REGRESSED)
        self.assertEqual(data["results"][0]["throughput"], "101.45 Melem/s")
        self.assertEqual(data["summary"]["regressions"], 1)
        self.assertEqual(data["summary"]["severe_regressions"], 0)
        self.assertEqual(code, 1)

    def test_throughput_regression_at_the_threshold_is_not_severe(self):
        for change, severe, exit_code in (("+25.000%", 0, 1), ("+25.001%", 1, 2)):
            code, data, _, _ = self.run_parser(TRANSPORT_CI.replace("+36.724%", change))
            self.assertEqual(data["summary"]["regressions"], 1)
            self.assertEqual(data["summary"]["severe_regressions"], severe)
            self.assertEqual(code, exit_code)

    def test_change_is_not_taken_from_the_next_benchmark(self):
        # Without its change block, the first benchmark must not borrow the
        # second one's, with or without "Benchmarking" lines between them.
        head = THROUGHPUT_REGRESSED.split("                 change:\n")[0]
        second = THROUGHPUT_REGRESSED.replace("/box/", "/other/")
        bare = "\n".join(l for l in second.split("\n") if not l.startswith("Benchmarking"))
        for following in (second, bare):
            _, data, _, _ = self.run_parser(head + following)
            first, other = data["results"]
            self.assertIsNone(first["change_percent"])
            self.assertEqual(first["change_type"], "new")
            self.assertEqual(data["summary"]["new"], 1)
            self.assertEqual(other["name"], "allocation/packet_data/other/64")
            self.assertEqual(other["change_percent"], "+65.071%")
            self.assertEqual(other["change_type"], "regression")


if __name__ == "__main__":
    unittest.main()
