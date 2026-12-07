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

# run_case <label> <want-exit> <want-line-regex> <name> <version> [env...]
run_case() {
  local label="$1" want="$2" re="$3" name="$4" ver="$5"; shift 5
  local d="$tmp/$label" out rc
  make_repo "$d" "$name" "$ver"
  out="$(cd "$d" && env "$@" scripts/rustsec-watch.sh scheduled 2>&1)"; rc=$?
  if [ "$rc" -eq "$want" ] && grep -qE "$re" <<<"$out"; then
    echo "ok   - $label"
  else
    echo "FAIL - $label: exit $rc (want $want), expected a line matching: $re"
    printf '%s\n' "$out" | tail -15 | sed 's/^/       /'
    fail=1
  fi
}

# The WASM runtime gates: a wasmtime advisory fails the scheduled run.
run_case wasmtime_advisory_gates 1 '^::error::NEW gating advisory RUSTSEC-2026-0633 wasmtime 48\.0\.10 ' wasmtime 48.0.10

# A baselined advisory is tolerated through its expiry date, then fails. The first
# case checks the advisory itself rather than the exit code, so a later,
# unrelated advisory against the same old version cannot turn this test red.
d="$tmp/baselined_curve25519_tolerated"
make_repo "$d" curve25519-dalek 4.1.3
out="$(cd "$d" && RUSTSEC_TODAY=2027-03-01 scripts/rustsec-watch.sh scheduled 2>&1)"
if grep -qE '^known: RUSTSEC-2026-0620 curve25519-dalek 4\.1\.3' <<<"$out" && ! grep -q '^::error::.*RUSTSEC-2026-0620' <<<"$out"; then
  echo "ok   - baselined_curve25519_tolerated"
else
  echo "FAIL - baselined_curve25519_tolerated: RUSTSEC-2026-0620 was not reported as known"
  printf '%s\n' "$out" | tail -15 | sed 's/^/       /'
  fail=1
fi
run_case baselined_curve25519_expires 1 '^::error::baseline entry for RUSTSEC-2026-0620 curve25519-dalek 4\.1\.3 EXPIRED on 2027-03-01' curve25519-dalek 4.1.3 RUSTSEC_TODAY=2027-03-02

# The gating set covers the runtime's interpreter, compiler and allocator,
# and not crates outside the sandbox.
stack_re="$(grep -oE "^stack_re='[^']+'" "$here/rustsec-watch.sh" | cut -d"'" -f2)"
for c in wasmtime wasmtime-environ wasmtime-internal-cranelift cranelift-codegen wasmparser pulley-interpreter regalloc2 rustls curve25519-dalek; do
  if awk -v re="$stack_re" -v c="$c" 'BEGIN { exit !(c ~ re) }'; then echo "ok   - $c gates"; else echo "FAIL - $c does not gate"; fail=1; fi
done
for c in wasm-encoder wat serde_json tokio; do
  if awk -v re="$stack_re" -v c="$c" 'BEGIN { exit (c ~ re) }'; then echo "ok   - $c does not gate"; else echo "FAIL - $c gates"; fail=1; fi
done

exit "$fail"
