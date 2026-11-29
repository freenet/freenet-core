#!/usr/bin/env bash
# Regression test for verify-version-decision.sh — the decision gate that
# gateway-update.yml uses to decide whether a gateway update succeeded.
#
# This is the exact vega v0.2.71 incident path:
#   - present `service_active:false` MUST NOT report success (the load-bearing
#     assertion: that is what let the down gateway look healthy);
#   - an ABSENT field classifies as `success-fallback` (backward-compat token
#     for agents predating the field). NOTE: the token is not itself an
#     "accept" — since #4492 the consumer workflow fails closed on it by
#     default; this test pins the classifier, not the consumer's policy;
#   - present `service_active:true` + matching version MUST report success.
#
# The real function is sourced (not copied) so the test cannot drift from the
# code the workflow runs — mirroring announce-to-river_test.sh.
#
# Run manually: bash scripts/release-agent/verify-version-decision_test.sh
# Also wired into CI (the Fmt job in .github/workflows/ci.yml).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DECISION_SH="$SCRIPT_DIR/verify-version-decision.sh"

if [[ ! -f "$DECISION_SH" ]]; then
    echo "FAIL: $DECISION_SH not found" >&2
    exit 1
fi

if ! command -v jq >/dev/null 2>&1; then
    echo "FAIL: jq is required for this test" >&2
    exit 1
fi

# Source the real implementation.
# shellcheck source=scripts/release-agent/verify-version-decision.sh
source "$DECISION_SH"

FAILURES=0
check() {
    # check <description> <response-json> <target-version> <expected-decision>
    local desc="$1" response="$2" target="$3" expected="$4" actual
    actual=$(verify_version_decision "$response" "$target")
    if [[ "$actual" == "$expected" ]]; then
        echo "ok   - $desc"
    else
        echo "FAIL - $desc (got '$actual', expected '$expected')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

TARGET="0.2.71"

# ── New agent, binary on target ──────────────────────────────────────

# Service active → confirmed success.
check "new agent: binary on target + service active → success" \
    '{"version":"0.2.71","binary_path":"/x","service_active":true,"managed_service":"freenet-gateway"}' \
    "$TARGET" "success"

# THE load-bearing assertion: service failed (the vega case) → MUST keep
# waiting, never report success. If this regresses, a down gateway looks
# healthy again.
check "new agent: binary on target + service FAILED (vega case) → wait" \
    '{"version":"0.2.71","binary_path":"/x","service_active":false,"managed_service":"freenet-gateway"}' \
    "$TARGET" "wait"

# Custom managed_service name (vega's secondary instance) still works.
check "new agent: custom managed_service + failed → wait" \
    '{"version":"0.2.71","service_active":false,"managed_service":"freenet-gateway-hector"}' \
    "$TARGET" "wait"

# ── Old agent: no service_active field (backward compat) ─────────────

check "old agent: binary on target, no service_active → success-fallback" \
    '{"version":"0.2.71","binary_path":"/x"}' \
    "$TARGET" "success-fallback"

# ── Not yet converged ────────────────────────────────────────────────

check "new agent: binary still old + service active → wait" \
    '{"version":"0.2.70","binary_path":"/x","service_active":true}' \
    "$TARGET" "wait"

check "old agent: binary still old, no field → wait" \
    '{"version":"0.2.70","binary_path":"/x"}' \
    "$TARGET" "wait"

# ── Unreachable / malformed responses ────────────────────────────────

# Empty body (curl failed / connection refused during restart) → wait.
check "unreachable gateway (empty response) → wait" \
    '' "$TARGET" "wait"

# Malformed JSON → jq errors are swallowed, treated as not-converged.
check "malformed JSON response → wait" \
    'this is not json' "$TARGET" "wait"

# A null service_active with matching version is treated as not-active.
# (Field is present-but-null: has() is true, value coalesces to false → wait.)
check "new agent: service_active null + binary on target → wait" \
    '{"version":"0.2.71","service_active":null}' \
    "$TARGET" "wait"

# ── fallback_decision: consumer policy for the success-fallback token (#4492) ──
#
# This is the load-bearing fail-closed default: a missing service_active field
# must NOT be accepted as success unless the operator explicitly opts in.

check_fallback() {
    # check_fallback <description> <token> <allow> <expected>
    local desc="$1" token="$2" allow="$3" expected="$4" actual
    actual=$(fallback_decision "$token" "$allow")
    if [[ "$actual" == "$expected" ]]; then
        echo "ok   - $desc"
    else
        echo "FAIL - $desc (got '$actual', expected '$expected')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

# Default (no opt-in): fall back is NOT accepted — fail closed. The empty
# string is what the release-trigger path passes (no workflow input).
check_fallback "success-fallback + allow empty → hold (fail closed, release path)" \
    "success-fallback" "" "hold"
check_fallback "success-fallback + allow=false → hold (fail closed)" \
    "success-fallback" "false" "hold"
check_fallback "success-fallback + allow=garbage → hold (only exact 'true' opts in)" \
    "success-fallback" "yes" "hold"
# Explicit opt-in: accepted.
check_fallback "success-fallback + allow=true → accept (explicit opt-in)" \
    "success-fallback" "true" "accept"
# Any non-fallback token never routes through here as accept.
check_fallback "wait token + allow=true → hold (only success-fallback can accept)" \
    "wait" "true" "hold"

# ── stability gate: consecutive-success requirement (#4567) ───────────
#
# The verify loop must require N CONSECUTIVE `success` polls before declaring
# convergence, so a gateway that comes up active then dies within the window
# (flap-after-up) is NOT reported green off a single lucky poll.

# ── end-to-end poll sequences: the load-bearing #4567 assertions ──────
#
# Replays a sequence of /version responses through the SAME streak logic the
# workflow runs, asserting whether the update would be confirmed within the
# window. `confirmed` is true iff the streak reaches REQUIRED at any poll.
replay_confirms() {
    # replay_confirms <required> <token...> → echoes "yes" or "no"
    local required="$1"; shift
    local streak=0 token
    for token in "$@"; do
        streak=$(stability_streak "$token" "$streak")
        if [[ "$(stability_confirmed "$streak" "$required")" == "confirm" ]]; then
            echo "yes"
            return 0
        fi
    done
    echo "no"
}

# Assertion dispatcher: `check_stability <kind> <description> <args...>`.
# `kind` selects the function under test (streak | confirmed | replay).
# Named with the `check_` prefix so it stays visible to the fix:-PR
# regression-test lint without colliding with `check()` above (SC2218).
check_stability() {
    local kind="$1" desc="$2"; shift 2
    local expected actual
    case "$kind" in
        streak)
            # check_stability streak <description> <token> <prev> <expected-new-streak>
            expected="$3"
            actual=$(stability_streak "$1" "$2")
            ;;
        confirmed)
            # check_stability confirmed <description> <streak> <required> <expected>
            expected="$3"
            actual=$(stability_confirmed "$1" "$2")
            ;;
        replay)
            # check_stability replay <description> <expected> <required> <token...>
            expected="$1"; shift
            actual=$(replay_confirms "$@")
            ;;
        *)
            echo "FAIL - unknown check kind '$kind'" >&2
            FAILURES=$((FAILURES + 1))
            return
            ;;
    esac
    if [[ "$actual" == "$expected" ]]; then
        echo "ok   - $desc"
    else
        echo "FAIL - $desc (got '$actual', expected '$expected')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

# stability_streak: success increments, anything else resets to 0.
check_stability streak "success increments the streak" "success" "1" "2"
check_stability streak "success from 0 starts the streak" "success" "0" "1"
check_stability streak "wait resets the streak (flap-after-up)" "wait" "2" "0"
check_stability streak "success-fallback resets the streak" "success-fallback" "2" "0"

# stability_confirmed: confirm only once the streak reaches the requirement.
check_stability confirmed "below requirement → keep polling" "1" "3" "keep-polling"
check_stability confirmed "one short → keep polling" "2" "3" "keep-polling"
check_stability confirmed "at requirement → confirm" "3" "3" "confirm"
check_stability confirmed "above requirement → confirm" "4" "3" "confirm"
# Misconfiguration guard: required<1 must still demand at least one success
# (never confirm on a zero streak — that would disable the gate entirely).
check_stability confirmed "required=0 clamped to 1: zero streak → keep polling" "0" "0" "keep-polling"
check_stability confirmed "required=0 clamped to 1: one success → confirm" "1" "0" "confirm"

# THE bug: up on the first poll, then dies → must NOT confirm (was the latch).
check_stability replay "flap-after-up (success then dead) must NOT confirm" \
    "no" 3 success wait wait wait wait
# Sustained health → confirms.
check_stability replay "sustained up (3 consecutive) confirms" \
    "yes" 3 success success success
# A single transient false DURING convergence must not permanently fail: the
# streak resets but a subsequent sustained run still confirms.
check_stability replay "transient false mid-convergence then sustained-up confirms" \
    "yes" 3 wait success wait success success success
# Crash-loop that keeps flapping never accumulates the run → never confirms
# (fails closed at the deadline in the workflow).
check_stability replay "crash-loop flapping never confirms" \
    "no" 3 success wait success wait success wait
# Normal restart gap BEFORE first success only delays the streak start.
check_stability replay "restart gap before first success still confirms" \
    "yes" 3 wait wait success success success

# ── semver_lt direct boundary tests ──────────────────────────────────

check_semver_lt() {
    local desc="$1" a="$2" b="$3" expected="$4" actual="false"
    if semver_lt "$a" "$b"; then
        actual="true"
    fi
    if [[ "$actual" == "$expected" ]]; then
        echo "ok   - $desc"
    else
        echo "FAIL - $desc (got '$actual', expected '$expected')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

check_semver_lt "semver_lt: minor bump 0.2.9 < 0.3.0 -> true" "0.2.9" "0.3.0" "true"
check_semver_lt "semver_lt: minor reverse 0.3.0 < 0.2.9 -> false" "0.3.0" "0.2.9" "false"
check_semver_lt "semver_lt: equal versions 1.0.0 < 1.0.0 -> false" "1.0.0" "1.0.0" "false"
check_semver_lt "semver_lt: leading zero 0.2.09 < 0.2.10 (no octal error) -> true" "0.2.09" "0.2.10" "true"
check_semver_lt "semver_lt: prerelease rejected -> false" "1.0.0-rc1" "1.0.0" "false"
check_semver_lt "semver_lt: empty input rejected -> false" "" "1.0.0" "false"
check_semver_lt "semver_lt: garbage input rejected -> false" "abc" "1.0.0" "false"
check_semver_lt "semver_lt: v-prefixed rejected by raw semver_lt -> false" "v0.2.9" "0.2.10" "false"

# ── latest_release_decision (GitHub /releases/latest lag handling) ───

check_latest() {
    local desc="$1" latest="$2" target="$3" expected="$4" actual
    actual=$(latest_release_decision "$latest" "$target")
    if [[ "$actual" == "$expected" ]]; then
        echo "ok   - $desc"
    else
        echo "FAIL - $desc (got '$actual', expected '$expected')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

check_latest "latest matches target -> match" "1.0.0" "1.0.0" "match"
check_latest "v-prefixed latest matches target -> match" "v1.0.0" "1.0.0" "match"
check_latest "v-prefixed target matches latest -> match" "1.0.0" "v1.0.0" "match"
check_latest "latest lags target (patch) -> wait" "0.2.167" "0.2.168" "wait"
check_latest "latest lags target (minor) -> wait" "0.2.167" "0.3.0" "wait"
check_latest "latest lags target (multi-digit patch 9 < 10) -> wait" "0.2.9" "0.2.10" "wait"
check_latest "latest lags target (major bump 0.2.167 -> 1.0.0) -> wait" "0.2.167" "1.0.0" "wait"
check_latest "empty latest (transient API error) -> wait" "" "1.0.0" "wait"
check_latest "both empty must not falsely match -> wait" "" "" "wait"
check_latest "unparseable latest (null / prerelease) -> wait" "null" "1.0.0" "wait"
check_latest "prerelease latest -> wait" "1.0.0-rc1" "1.0.0" "wait"
check_latest "target strictly older than latest (patch) -> older" "0.2.10" "0.2.9" "older"
check_latest "target strictly older than latest (minor) -> older" "0.3.0" "0.2.167" "older"
check_latest "target strictly older than latest (major) -> older" "1.0.0" "0.2.167" "older"

# ── update_post_decision (POST /update retry vs fast-fail) ───────────

check_post() {
    local desc="$1" status="$2" body="$3" target="$4" expected="$5" actual
    actual=$(update_post_decision "$status" "$body" "$target")
    if [[ "$actual" == "$expected" ]]; then
        echo "ok   - $desc"
    else
        echo "FAIL - $desc (got '$actual', expected '$expected')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

check_post "HTTP 202 -> accepted" "202" '{"accepted":true}' "1.0.0" "accepted"
check_post "HTTP 200 -> accepted" "200" '{"no_op":true}' "1.0.0" "accepted"
check_post "HTTP 409 -> in-flight" "409" "update already in progress" "1.0.0" "in-flight"
check_post "HTTP 429 -> rate-limited" "429" "rate limited" "1.0.0" "rate-limited"
check_post "HTTP 502 (GitHub lookup failed) -> retry" "502" "GitHub lookup failed" "1.0.0" "retry"
check_post "HTTP 503 -> retry" "503" "update in progress" "1.0.0" "retry"
check_post "HTTP 504 -> retry" "504" "gateway timeout" "1.0.0" "retry"
check_post "HTTP 000 (curl transport error) -> retry" "000" "" "1.0.0" "retry"
check_post "HTTP 500 internal error -> fail" "500" "internal server error" "1.0.0" "fail"
check_post "HTTP 403 stale GitHub latest behind target -> retry" \
    "403" "requested version 1.0.0 does not match GitHub latest 0.2.167" "1.0.0" "retry"
check_post "HTTP 403 stale v-prefixed latest and target -> retry" \
    "403" "requested version v1.0.0 does not match GitHub latest v0.2.167" "v1.0.0" "retry"
check_post "HTTP 403 GitHub latest equal to target -> fail" \
    "403" "requested version 1.0.0 does not match GitHub latest 1.0.0" "1.0.0" "fail"
check_post "HTTP 403 GitHub latest ahead of target -> fail" \
    "403" "requested version 0.2.167 does not match GitHub latest 1.0.0" "0.2.167" "fail"
check_post "HTTP 403 prerelease suffix on latest must not truncate -> fail" \
    "403" "requested version 1.0.0 does not match GitHub latest 0.9.0-rc1" "1.0.0" "fail"
check_post "HTTP 403 malformed four-part version must not truncate -> fail" \
    "403" "requested version 0.2.10 does not match GitHub latest 0.2.9.1" "0.2.10" "fail"
check_post "HTTP 403 downgrade refusal -> fail" \
    "403" "refusing to downgrade from 1.0.0 to 0.2.167" "0.2.167" "fail"
check_post "HTTP 403 empty/HTML body -> fail" \
    "403" "<html>403 Forbidden</html>" "1.0.0" "fail"
check_post "HTTP 401 bad signature -> fail" "401" "invalid signature" "1.0.0" "fail"
check_post "HTTP 400 malformed body -> fail" "400" "bad request" "1.0.0" "fail"

# ── Workflow wiring pins (statement-position, non-comment) ───────────

WORKFLOW_YML="$SCRIPT_DIR/../../.github/workflows/gateway-update.yml"
check_workflow_pin() {
    local desc="$1" pattern="$2"
    if grep -Eq "$pattern" "$WORKFLOW_YML"; then
        echo "ok   - $desc"
    else
        echo "FAIL - $desc (pattern not found: $pattern)" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

check_workflow_pin "gateway-update.yml invokes latest_release_decision at statement position" \
    '^[[:space:]]*DECISION=\$\(latest_release_decision '
check_workflow_pin "gateway-update.yml invokes update_post_decision at statement position" \
    '^[[:space:]]*DECISION=\$\(update_post_decision '
check_workflow_pin "gateway-update.yml sources verify-version-decision.sh in multiple jobs" \
    '^[[:space:]]*source scripts/release-agent/verify-version-decision\.sh$'
if (( $(grep -Ec '^[[:space:]]*source scripts/release-agent/verify-version-decision\.sh$' "$WORKFLOW_YML") >= 3 )); then
    echo "ok   - gateway-update.yml sources verify-version-decision.sh in plan, post, and verify"
else
    echo "FAIL - gateway-update.yml must source verify-version-decision.sh in plan, post, and verify" >&2
    FAILURES=$((FAILURES + 1))
fi
if (( $(grep -Ec '^[[:space:]]*-[[:space:]]+uses:[[:space:]]+actions/checkout@v7$' "$WORKFLOW_YML") >= 2 )); then
    echo "ok   - gateway-update.yml checks out repo in both plan and rollout"
else
    echo "FAIL - gateway-update.yml must check out repo in both plan and rollout" >&2
    FAILURES=$((FAILURES + 1))
fi

# ── result ────────────────────────────────────────────────────────────

if (( FAILURES > 0 )); then
    echo "$FAILURES verify-version-decision.sh test(s) failed" >&2
    exit 1
fi
echo "All verify-version-decision.sh tests passed."
