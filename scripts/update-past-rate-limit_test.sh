#!/usr/bin/env bash
# Test of scripts/update-past-rate-limit.sh with a fake updater and no waiting.
set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=scripts/update-past-rate-limit.sh
source scripts/update-past-rate-limit.sh

BUDGET=$RATE_LIMIT_WAIT_LEFT
LIMITED="GitHub is rate-limiting release checks from this network address, so Freenet could not confirm the latest version. The node will retry automatically"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
failures=0

sleep() { echo "$1" >>"$TMP/slept"; }
fail() {
    echo "FAIL_CALLED $*"
    exit 1
}
# Answers with the next line of $TMP/answers: an exit status, then the output.
fake_update() {
    local answer
    [ "$*" = "update --force" ] || { echo "wrong arguments: $*"; exit 99; }
    answer=$(head -n 1 "$TMP/answers")
    [ -n "$answer" ] || { echo "one call too many"; exit 99; }
    sed -i 1d "$TMP/answers"
    rc=${answer%% *}
    out=${answer#* }
}
# $1: name; $2: expected result; $3: expected waits; the rest: the answers.
check() {
    local name=$1 want=$2 waits=$3 got slept
    shift 3
    printf '%s\n' "$@" >"$TMP/answers"
    : >"$TMP/slept"
    got=$(
        RATE_LIMIT_WAIT_LEFT=$BUDGET
        update_past_rate_limit fake_update update --force
        # A second update in the same job shares the budget.
        if [ -s "$TMP/answers" ]; then update_past_rate_limit fake_update update --force; fi
        echo "rc=$rc"
    ) || true
    got=$(tail -n 1 <<<"$got")
    slept=$(xargs <"$TMP/slept")
    # shellcheck disable=SC2053 # $want is a pattern
    if [[ $got == $want ]] && [ "$slept" = "$waits" ] && [ ! -s "$TMP/answers" ]; then
        echo "ok - $name"
    else
        echo "not ok - $name: got '$got' after waits '$slept', expected '$want' after '$waits'"
        failures=$((failures + 1))
    fi
}

check "an update that works runs once" "rc=0" "" "0 Update complete"
check "waits for the time GitHub gave" "rc=0" "1620" "2 $LIMITED in about 26 minutes." "0 Update complete"
check "understands seconds" "rc=0" "150" "2 $LIMITED in about 90 seconds." "0 Update complete"
check "waits without a time from GitHub" "rc=0" "900" "2 $LIMITED within the hour." "0 Update complete"
check "a full window fits in the budget" "rc=0" "3660" "2 $LIMITED in about 60 minutes." "0 Update complete"
check "another failure after a wait is not hidden" "rc=1" "1620" "2 $LIMITED in about 26 minutes." "1 Error: checksum mismatch"
check "another failure is not retried" "rc=1" "" "1 Error: checksum mismatch"
check "exit 2 for another reason is not retried" "rc=2" "" "2 Already up to date"
check "the text with another exit status is not retried" "rc=1" "" "1 $LIMITED in about 26 minutes."
check "gives up when the wait is too long" "FAIL_CALLED INFRASTRUCTURE*not tested*" "" "2 $LIMITED in about 120 minutes."
check "gives up when GitHub keeps refusing" "FAIL_CALLED INFRASTRUCTURE*not tested*" "900 900 900 900" \
    "2 $LIMITED within the hour." "2 $LIMITED within the hour." "2 $LIMITED within the hour." \
    "2 $LIMITED within the hour." "2 $LIMITED within the hour."
check "two updates share the budget" "FAIL_CALLED INFRASTRUCTURE*not tested*" "3060" \
    "2 $LIMITED in about 50 minutes." "0 Update complete" "2 $LIMITED in about 50 minutes."

# What the updater really prints and returns.
pinned() { # $1: file; $2: text
    if grep -qF -- "$2" "crates/core/src/bin/commands/$1"; then
        echo "ok - $1 has: $2"
    else
        echo "not ok - $1 no longer has '$2': adapt scripts/update-past-rate-limit.sh and this test"
        failures=$((failures + 1))
    fi
}
pinned auto_update.rs '"GitHub is rate-limiting release checks from this network address'
pinned auto_update.rs 'will retry automatically {when}'
pinned auto_update.rs '"in about {} minutes"'
pinned auto_update.rs '"in about {} seconds"'
pinned update.rs 'pub const EXIT_CODE_ALREADY_UP_TO_DATE: i32 = 2;'

[ "$failures" -eq 0 ] || { echo "$failures failed"; exit 1; }
echo "PASSED"
