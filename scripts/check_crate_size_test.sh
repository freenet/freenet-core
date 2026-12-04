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

exit $((FAILURES > 0))
