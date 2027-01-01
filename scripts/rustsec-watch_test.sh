#!/usr/bin/env bash
# Self-test for scripts/rustsec-watch.sh: runs the real script in scratch git
# repos whose Cargo.lock holds one known-vulnerable crate, and checks which
# findings gate. Needs cargo-audit and network access to the advisory database,
# like the watch itself. Exit 0 when every case passes.
set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
fail=0

# Fetch the advisory database once, with retries, and run every case offline,
# so a network failure is reported as one and not as a gating regression.
fetched=0
for attempt in 1 2 3; do
  if cargo audit --file "$here/rustsec-watch-fixture.lock" --json >/dev/null 2>"$tmp/fetch.err" \
     || [ "$?" -eq 1 ]; then
    fetched=1; break
  fi
  echo "advisory database fetch attempt $attempt failed; retrying" >&2
  sleep $((attempt * 10))
done
if [ "$fetched" -ne 1 ]; then
  echo "FAIL - could not fetch the RustSec advisory database (network or cargo-audit problem, not a gating regression):"
  sed 's/^/       /' "$tmp/fetch.err" | tail -10
  exit 1
fi
export RUSTSEC_AUDIT_ARGS=--no-fetch

pkg() { printf '[[package]]\nname = "%s"\nversion = "%s"\nsource = "registry+https://github.com/rust-lang/crates.io-index"\n\n' "$1" "$2"; }

# make_repo <dir> <name> <version>: a git repo with the watch, its fixture,
# a test baseline (one curve25519-dalek 4.1.3 entry expiring 2027-03-01,
# independent of the real baseline), and a Cargo.lock holding the one crate.
# shellcheck disable=SC2015 # the "|| fail" is meant to catch a failure in any step of the chain
make_repo() {
  mkdir -p "$1/scripts" \
    && cp "$here/rustsec-watch.sh" "$here/rustsec-watch-fixture.lock" "$1/scripts/" \
    && printf 'RUSTSEC-2026-0620\tcurve25519-dalek\t4.1.3\thttps://example.invalid/track\t2027-03-01\n' >"$1/scripts/rustsec-baseline.tsv" \
    && { echo 'version = 3'; echo; pkg "$2" "$3"; } >"$1/Cargo.lock" \
    && git -C "$1" init -q \
    || { echo "FAIL - setup of $1"; exit 1; }
}

# check <label> <exit> <want-exit> <want-line-regex> <output>
check() {
  if [ "$2" -eq "$3" ] && grep -qE "$4" <<<"$5"; then
    echo "ok   - $1"
  else
    echo "FAIL - $1: exit $2 (want $3), expected a line matching: $4"
    printf '%s\n' "$5" | tail -15 | sed 's/^/       /'
    fail=1
  fi
}

# run_case <label> <want-exit> <want-line-regex> <name> <version> [env...]
run_case() {
  local label="$1" want="$2" re="$3" name="$4" ver="$5"; shift 5
  local d="$tmp/$label" out rc
  make_repo "$d" "$name" "$ver"
  out="$(cd "$d" && env "$@" scripts/rustsec-watch.sh scheduled 2>&1)"; rc=$?
  check "$label" "$rc" "$want" "$re" "$out"
}

# Every crate gates: the WASM runtime, and one that no list of ours names.
run_case wasmtime_advisory_gates 1 '^::error::NEW advisory RUSTSEC-2026-0633 wasmtime 48\.0\.10 ' wasmtime 48.0.10
run_case unsound_gates 1 '^::error::NEW advisory RUSTSEC-2026-0386 tokio 1\.53\.1 \(unsound' tokio 1.53.1
run_case any_crate_gates 1 '^::error::NEW advisory RUSTSEC-2021-0003 smallvec 1\.6\.0 ' smallvec 1.6.0

# A baselined advisory is tolerated through its expiry date, then fails. The first
# case checks the advisory itself rather than the exit code, so a later,
# unrelated advisory against the same old version cannot turn this test red.
d="$tmp/baselined_curve25519_tolerated"
make_repo "$d" curve25519-dalek 4.1.3
out="$(cd "$d" && RUSTSEC_TODAY=2027-03-01 scripts/rustsec-watch.sh scheduled 2>&1)"
if grep -qE '^accepted: RUSTSEC-2026-0620 curve25519-dalek 4\.1\.3' <<<"$out" && ! grep -q '^::error::.*RUSTSEC-2026-0620' <<<"$out"; then
  echo "ok   - baselined_curve25519_tolerated"
else
  echo "FAIL - baselined_curve25519_tolerated: RUSTSEC-2026-0620 was not reported as accepted"
  printf '%s\n' "$out" | tail -15 | sed 's/^/       /'
  fail=1
fi
run_case baselined_curve25519_expires 1 '^::error::baseline entry for RUSTSEC-2026-0620 curve25519-dalek 4\.1\.3 EXPIRED' curve25519-dalek 4.1.3 RUSTSEC_TODAY=2027-03-02

# An entry without a reason or a valid expiry accepts nothing.
d="$tmp/malformed_entry_gates"
make_repo "$d" curve25519-dalek 4.1.3
printf 'RUSTSEC-2026-0620\tcurve25519-dalek\t4.1.3\t\t2027-03-01\n' >"$d/scripts/rustsec-baseline.tsv"
out="$(cd "$d" && RUSTSEC_TODAY=2027-01-01 scripts/rustsec-watch.sh scheduled 2>&1)"; rc=$?
check malformed_entry_gates "$rc" 1 '^::error::baseline entry for RUSTSEC-2026-0620 curve25519-dalek 4\.1\.3 needs a reason' "$out"

# list <ref> reads the lockfile at that ref and the baseline of the working
# tree, and prints findings, and nothing else, on stdout.
d="$tmp/list"
make_repo "$d" smallvec 1.6.0
# shellcheck disable=SC2015 # the "|| exit" is meant to catch a failure in any step of the chain
git -C "$d" add -A && git -C "$d" -c user.name=t -c user.email=t@example.invalid commit -qm old && git -C "$d" tag v1 \
  || { echo "FAIL - setup of $d"; exit 1; }
{ echo 'version = 3'; echo; pkg not-a-real-crate-for-this-test 1.0.0; } >"$d/Cargo.lock"
out="$(cd "$d" && scripts/rustsec-watch.sh list v1 2>/dev/null)"; rc=$?
check list_reports_the_ref "$rc" 1 $'^RUSTSEC-2021-0003\tsmallvec\t1\\.6\\.0\tvulnerability\tCargo\\.lock\t' "$out"
if grep -qvE '^RUSTSEC-' <<<"$out"; then echo "FAIL - list printed something other than findings on stdout"; fail=1; else echo "ok   - list_stdout_is_findings_only"; fi
out="$(cd "$d" && scripts/rustsec-watch.sh list 2>/dev/null)"; rc=$?
check list_defaults_to_the_working_tree "$rc" 0 '^$' "$out"
# Accept everything the old lockfile has, in the working tree only.
(cd "$d" && scripts/rustsec-watch.sh list v1 2>/dev/null) | awk -F'\t' '{ printf "%s\t%s\t%s\tnot used\t2099-01-01\n", $1, $2, $3 }' >"$tmp/accepted.tsv"
cp "$tmp/accepted.tsv" "$d/scripts/rustsec-baseline.tsv"
out="$(cd "$d" && scripts/rustsec-watch.sh list v1 2>/dev/null)"; rc=$?
check list_uses_the_current_baseline "$rc" 0 '^$' "$out"
out="$(cd "$d" && RUSTSEC_TODAY=2099-01-02 scripts/rustsec-watch.sh list v1 2>/dev/null)"; rc=$?
check list_reports_expired_entries "$rc" 1 '^RUSTSEC-2021-0003' "$out"
out="$(cd "$d" && scripts/rustsec-watch.sh list no-such-ref 2>/dev/null)"; rc=$?
check list_bad_ref_is_not_an_all_clear "$rc" 3 '^$' "$out"

# An empty or surplus argument is refused, not read as "the working tree".
for args in 'list|' 'list|v1|junk' 'scheduled|v1' 'pr|' 'pr'; do
  IFS='|' read -ra argv <<<"$args|end"; unset 'argv[-1]'
  out="$(cd "$d" && scripts/rustsec-watch.sh "${argv[@]}" 2>&1)"; rc=$?
  check "refuses_arguments_$args" "$rc" 2 '^usage: ' "$out"
done

# A run that finds nothing says nothing alarming (this lockfile has no fork).
out="$(cd "$d" && scripts/rustsec-watch.sh scheduled 2>&1)"; rc=$?
check clean_run_passes "$rc" 0 '^findings .*: 0$' "$out"
if grep -q '::error::' <<<"$out"; then echo "FAIL - a clean run printed an error"; fail=1; else echo "ok   - clean_run_prints_no_error"; fi

# pr: only what the change adds counts.
d="$tmp/pr"
make_repo "$d" smallvec 1.6.0
# shellcheck disable=SC2015 # as above
git -C "$d" add -A && git -C "$d" -c user.name=t -c user.email=t@example.invalid commit -qm base && git -C "$d" tag base \
  || { echo "FAIL - setup of $d"; exit 1; }
out="$(cd "$d" && scripts/rustsec-watch.sh pr base 2>&1)"; rc=$?
check pr_ignores_existing_findings "$rc" 0 '^no new findings' "$out"
pkg wasmtime 48.0.10 >>"$d/Cargo.lock"
out="$(cd "$d" && scripts/rustsec-watch.sh pr base 2>&1)"; rc=$?
check pr_fails_on_an_added_finding "$rc" 1 'RUSTSEC-2026-0633' "$out"
if grep -q 'RUSTSEC-2021-0003' <<<"$out"; then echo "FAIL - pr reported an existing finding"; fail=1; else echo "ok   - pr_reports_only_the_added_finding"; fi

# A ref is audited with its own fork map, and a fork without one is an error
# with a message.
d="$tmp/fork"
make_repo "$d" freenet-quinn-proto 0.1.0
out="$(cd "$d" && scripts/rustsec-watch.sh list 2>&1)"; rc=$?
check fork_without_map_is_not_an_all_clear "$rc" 3 '^::error::freenet-quinn-proto is in the lockfile' "$out"
echo 'freenet-quinn-proto quinn-proto 0.9.2' >"$d/scripts/rustsec-fork-upstream.map"
# shellcheck disable=SC2015 # as above
git -C "$d" add -A && git -C "$d" -c user.name=t -c user.email=t@example.invalid commit -qm old && git -C "$d" tag v1 \
  || { echo "FAIL - setup of $d"; exit 1; }
echo 'freenet-quinn-proto not-a-real-crate-for-this-test 1.0.0' >"$d/scripts/rustsec-fork-upstream.map"
out="$(cd "$d" && scripts/rustsec-watch.sh list v1 2>/dev/null)"; rc=$?
check list_uses_the_fork_map_of_the_ref "$rc" 1 $'^RUSTSEC-2023-0063\tquinn-proto\t0\\.9\\.2\tvulnerability\tfork-upstream\t' "$out"

# What must never look like an all clear, or like findings.
d="$tmp/broken"
make_repo "$d" smallvec 1.6.0
mkdir "$d/bin" "$d/.cargo"
printf '#!/bin/sh\nexit 1\n' >"$d/bin/mv"; chmod +x "$d/bin/mv"
out="$(cd "$d" && PATH="$d/bin:$PATH" scripts/rustsec-watch.sh list 2>/dev/null)"; rc=$?
check failing_tool_exits_3 "$rc" 3 '^$' "$out"
printf '[advisories]\nignore = ["RUSTSEC-2021-0003"]\n' >"$d/.cargo/audit.toml"
out="$(cd "$d" && scripts/rustsec-watch.sh list 2>&1)"; rc=$?
check audit_config_cannot_hide_findings "$rc" 3 '^::error::cargo audit ran with settings' "$out"
rm -r "$d/.cargo"; : >"$d/Cargo.lock"
out="$(cd "$d" && scripts/rustsec-watch.sh list 2>&1)"; rc=$?
check empty_lockfile_is_not_an_all_clear "$rc" 3 '^::error::no packages in' "$out"

# The real baseline is well formed: five fields, a reason and a date.
if bad="$(grep -vE '^(#|$)' "$here/rustsec-baseline.tsv" | grep -vP '^RUSTSEC-\d{4}-\d{4}\t[^\t ]+\t[^\t ]+\t[^\t]*\S[^\t]*\t\d{4}-\d\d-\d\d$')"; then
  echo "FAIL - malformed line(s) in scripts/rustsec-baseline.tsv:"; printf '%s\n' "$bad"; fail=1
else
  echo "ok   - baseline_is_well_formed"
fi

exit "$fail"
