#!/usr/bin/env bash
# Tests for scripts/check_crate_size.sh. Run: bash scripts/check_crate_size_test.sh
set -uo pipefail
SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/check_crate_size.sh"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
FAILURES=0

run() { # run <size-bytes> -> exit code; stderr to $TMP/err
    rm -rf "$TMP/pkg"; mkdir -p "$TMP/pkg"
    head -c "$1" /dev/zero > "$TMP/pkg/x-1.0.0.crate"
    CRATE_SIZE_LIMIT=1000 CRATE_SIZE_WARN=900 bash "$SCRIPT" "$TMP/pkg" >"$TMP/out" 2>"$TMP/err"
}
check() { # check <desc> <actual> <expected>
    if [[ "$2" == "$3" ]]; then echo "ok   - $1"; else echo "FAIL - $1 (got '$2', expected '$3')" >&2; FAILURES=$((FAILURES + 1)); fi
}

run 500;  check "under warn threshold passes" "$?" 0
check "no warning when small" "$(grep -c warning "$TMP/err")" 0
run 950;  check "between warn and limit passes" "$?" 0
check "warns when close" "$(grep -c '::warning::' "$TMP/err")" 1
run 1000; check "exactly at the limit passes" "$?" 0
run 1001; check "one byte over fails" "$?" 1
check "error annotation emitted" "$(grep -c '::error::' "$TMP/err")" 1
rm -rf "$TMP/empty"; mkdir "$TMP/empty"
bash "$SCRIPT" "$TMP/empty" >/dev/null 2>&1; check "no crate found fails" "$?" 1

# Default directory is $CARGO_TARGET_DIR/package, and one bad crate among
# several fails the run.
rm -rf "$TMP/t"; mkdir -p "$TMP/t/package"
head -c 10 /dev/zero > "$TMP/t/package/a-1.crate"
head -c 2000 /dev/zero > "$TMP/t/package/b-1.crate"
CARGO_TARGET_DIR="$TMP/t" CRATE_SIZE_LIMIT=1000 bash "$SCRIPT" >/dev/null 2>&1; check "default dir via CARGO_TARGET_DIR, mixed crates fail" "$?" 1
rm "$TMP/t/package/b-1.crate"
CARGO_TARGET_DIR="$TMP/t" CRATE_SIZE_LIMIT=1000 bash "$SCRIPT" >/dev/null 2>&1; check "default dir via CARGO_TARGET_DIR passes" "$?" 0

# `cargo publish --dry-run` (cargo 1.95) leaves the crate in package/tmp-crate,
# not package/. The default must find it there, including an oversized one.
rm -rf "$TMP/p"; mkdir -p "$TMP/p/package/tmp-crate"
head -c 10 /dev/zero > "$TMP/p/package/tmp-crate/freenet-1.crate"
CARGO_TARGET_DIR="$TMP/p" CRATE_SIZE_LIMIT=1000 bash "$SCRIPT" >/dev/null 2>&1; check "default dir finds the cargo publish tmp-crate layout" "$?" 0
head -c 2000 /dev/zero > "$TMP/p/package/tmp-crate/freenet-1.crate"
CARGO_TARGET_DIR="$TMP/p" CRATE_SIZE_LIMIT=1000 bash "$SCRIPT" >/dev/null 2>&1; check "oversized crate in tmp-crate fails" "$?" 1

# Both default directories are scanned in one run: a small crate in package/
# must not hide an oversized one in tmp-crate/.
rm -rf "$TMP/b"; mkdir -p "$TMP/b/package/tmp-crate"
head -c 10 /dev/zero > "$TMP/b/package/a-1.crate"
head -c 2000 /dev/zero > "$TMP/b/package/tmp-crate/b-1.crate"
CARGO_TARGET_DIR="$TMP/b" CRATE_SIZE_LIMIT=1000 bash "$SCRIPT" >/dev/null 2>&1; check "oversized tmp-crate is not hidden by a small package/ crate" "$?" 1

# The PR-side check must run the same packaging command as the release, or the
# two can write the crate to different directories again (0.2.172).
ROOT="$(cd "$(dirname "$SCRIPT")/.." && pwd)"
ci_step=$(awk '/name: Verify freenet crate stays under the crates.io size limit/{f=1} f&&/^      - name:/&&!/crates.io size limit/{f=0} f' "$ROOT/.github/workflows/ci.yml")
check "ci.yml size step runs cargo publish -p freenet --dry-run" "$(grep -c 'cargo publish -p freenet --dry-run' <<<"$ci_step")" 1
check "ci.yml size step runs check_crate_size.sh" "$(grep -c 'check_crate_size.sh' <<<"$ci_step")" 1
check "release.yml packages with cargo publish -p freenet --dry-run (both jobs)" "$(grep -c '^ *cargo publish -p freenet --dry-run$' "$ROOT/.github/workflows/release.yml")" 2

exit $((FAILURES > 0))
