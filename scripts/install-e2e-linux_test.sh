#!/usr/bin/env bash
# Test of how scripts/install-e2e-linux.sh judges an update that did not
# happen: refused by GitHub's rate limit (not verified) or broken (a failure).
# Uses a fake node, updater and installer; needs no container and no network.
# shellcheck disable=SC2317,SC2329 # the sourced script calls the fakes
set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=scripts/install-e2e-linux.sh
source scripts/install-e2e-linux.sh

FREENET_E2E_OLD_VERSION=1.0.0
FREENET_E2E_NEW_VERSION=1.0.1
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
LOG=$TMP/service.log
failures=0

LIMIT="GitHub is rate-limiting release checks from this network address, so Freenet could not confirm the latest version."
REFUSED="2026-12-29T19:15:19Z  WARN freenet::commands::update: Update deferred: $LIMIT"
COOLING_DOWN="2026-12-29T19:17:02Z  WARN freenet::commands::update: Update check deferred: $LIMIT"
NODE_REFUSED="2026-12-29T19:17:02Z  WARN freenet::commands::auto_update: Update check deferred: $LIMIT"

# The fake machine: the node's PID and the version on disk. The node always
# runs the binary on disk.
PID=100
VERSION=$FREENET_E2E_OLD_VERSION
node_pid() { echo "$PID"; }
binary_version() { echo "$VERSION"; }
node_is_current_binary() { true; }
diag() { echo "DIAG"; }
sleep() { :; }
run_installer() {
    version=$1
    out=$2
    VERSION=$version
    echo "INSTALLED $version"
}
service() {
    echo "SERVICE $1"
    PID=$((PID + 1))
}
# The crash: what the supervisor logs and does then is up to the case.
kill() {
    [ "$*" = "-KILL 100" ] || { echo "wrong kill: $*"; exit 99; }
    after_crash
}
# The manual update: what it prints and returns is up to the case.
as_user() {
    [ "$*" = "$BIN update" ] || { echo "wrong command: $*"; exit 99; }
    manual_update
}

# $1: name; $2: 1 if the step must fail the run; $3: steps not verified; $4:
# text the output must have; the rest: the step. Its status goes to $TMP/status.
check() {
    local name=$1 want="failed=$2 unverified=$3" text=$4 got
    shift 4
    got=$(
        status=0
        "$@" || status=$?
        echo "$status" >"$TMP/status"
        echo "node runs $VERSION"
        echo "failed=$FAILED unverified=${#UNVERIFIED[@]}"
    ) || true
    if [ "$(tail -n 1 <<<"$got")" = "$want" ] && [[ $got == *"$text"* ]]; then
        echo "ok - $name"
    else
        echo "not ok - $name: expected '$want' and '$text', got:"
        echo "$got"
        failures=$((failures + 1))
    fi
}
check_status() { # $1: expected status of the step before
    if [ "$(cat "$TMP/status")" = "$1" ]; then
        echo "ok - ... and returns $1"
    else
        echo "not ok - ... returned $(cat "$TMP/status"), expected $1"
        failures=$((failures + 1))
    fi
}

# --- a crashed node

after_crash() { echo "updated" >>"$LOG"; VERSION=1.0.1; PID=101; }
echo "started" >"$LOG"
check "an updated and restarted node passes" 0 0 "" check_crash_update runit "$LOG"
check_status 0

for line in "$REFUSED" "$COOLING_DOWN"; do
    after_crash() { echo "$line" >>"$LOG"; PID=101; }
    echo "started" >"$LOG"
    check "a refused update with a restart is not verified" 0 1 \
        "::warning::NOT VERIFIED: GitHub rate-limits this runner, so the update by runit after a crash was not tested." \
        check_crash_update runit "$LOG"
    check_status 1
done

after_crash() { echo "$REFUSED" >>"$LOG"; VERSION=''; PID=101; }
echo "started" >"$LOG"
check "a refused update that broke the binary fails" 1 1 "::error::installed freenet reports version ''" \
    check_crash_update runit "$LOG"

after_crash() { echo "$REFUSED" >>"$LOG"; PID=101; }
echo "started" >"$LOG"
check "the refusal is shown" 0 1 $'logged since the crash:\n'"$REFUSED" check_crash_update runit "$LOG"

after_crash() { echo "$REFUSED" >>"$LOG"; PID=''; }
echo "started" >"$LOG"
check "a refused update without a restart fails" 1 0 "::error::after a crash, runit did not restart the node" \
    check_crash_update runit "$LOG"
check_status 1

after_crash() { echo "Error: checksum mismatch" >>"$LOG"; PID=101; }
echo "started" >"$LOG"
check "a failed update fails" 1 0 "::error::after a crash, runit did not update to 1.0.1" check_crash_update runit "$LOG"

echo "$REFUSED" >"$LOG"
check "a refusal logged before the crash excuses nothing" 1 0 "::error::after a crash, runit did not update to 1.0.1" \
    check_crash_update runit "$LOG"

after_crash() { echo "$NODE_REFUSED" >>"$LOG"; PID=101; }
echo "started" >"$LOG"
check "a refusal of the node's own check excuses nothing" 1 0 "::error::after a crash, runit did not update to 1.0.1" \
    check_crash_update runit "$LOG"

after_crash() { PID=101; }
rm -f "$LOG"
check "no log at all fails" 1 0 "::error::after a crash, runit did not update to 1.0.1" check_crash_update runit "$LOG"

# --- a manual update

manual_update() { VERSION=1.0.1; }
check "a manual update that works passes" 0 0 "SERVICE restart" check_manual_update runit service

manual_update() { echo "$REFUSED"; return 2; }
check "a refused manual update is not verified" 0 1 "NOT VERIFIED: GitHub rate-limits this runner, so a manual 'freenet update' under runit" \
    check_manual_update runit service
check "... and the run goes on with the latest release" 0 1 $'INSTALLED 1.0.1\nSERVICE restart\nnode runs 1.0.1' \
    check_manual_update runit service

manual_update() { echo "$REFUSED"; VERSION=''; return 2; }
check "a refused manual update that broke the binary fails" 1 1 "::error::installed freenet reports version ''" \
    check_manual_update runit service

manual_update() { :; }
check "a manual update that installs nothing fails" 1 0 "::error::installed freenet reports version '1.0.0', expected 1.0.1" \
    check_manual_update runit service

manual_update() { echo "$REFUSED"; return 1; }
check "another exit status fails" 1 0 "::error::freenet update exited 1" check_manual_update runit service

manual_update() { echo "You are already running the latest version."; return 2; }
check "exit 2 for another reason fails" 1 0 "::error::freenet update exited 2" check_manual_update runit service

# --- the end of the run

# inner_main exits, so its status is read here.
run_end() { # $1: FAILED; the rest: UNVERIFIED
    (
        FAILED=$1
        shift
        UNVERIFIED=("$@")
        inner_main none
    )
}
if got=$(run_end 0 "step one") && [[ $got == *"NOT VERIFIED on none"*"- step one"*"PASSED except"* ]]; then
    echo "ok - the summary repeats what was not verified"
else
    echo "not ok - the summary repeats what was not verified: $got"
    failures=$((failures + 1))
fi
if got=$(run_end 1 "step one"); then
    echo "not ok - a failure beside an unverified step passed: $got"
    failures=$((failures + 1))
else
    echo "ok - a failure beside an unverified step fails the run"
fi

# --- what the updater really logs and returns

pinned() { # $1: file; $2: text
    if grep -qF -- "$2" "crates/core/src/bin/commands/$1"; then
        echo "ok - $1 has: $2"
    else
        echo "not ok - $1 no longer has '$2': make UPDATE_REFUSED in scripts/install-e2e-linux.sh accept the new text beside the old, and adapt this test"
        failures=$((failures + 1))
    fi
}
pinned update.rs 'tracing::warn!("Update check deferred: {}", rate_limited.user_message());'
pinned update.rs 'tracing::warn!("Update deferred: {}", rate_limited.user_message());'
pinned update.rs 'pub const EXIT_CODE_ALREADY_UP_TO_DATE: i32 = 2;'
pinned auto_update.rs '"GitHub is rate-limiting release checks from this network address'

[ "$failures" -eq 0 ] || { echo "$failures failed"; exit 1; }
echo "PASSED"
