#!/usr/bin/env bash
# Tests for scripts/gateway_joins_below_floor.sh.
# Run: bash scripts/gateway_joins_below_floor_test.sh
set -uo pipefail
SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/gateway_joins_below_floor.sh"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
FAILURES=0
NOW=1800000000000000000 # ns
export GATEWAY_JOINS_NOW_NS=$NOW
H=3600000000000

check() { # check <desc> <actual> <expected>
    if [[ "$2" == "$3" ]]; then echo "ok   - $1"; else echo "FAIL - $1 (got '$2', expected '$3')" >&2; FAILURES=$((FAILURES + 1)); fi
}
summary() { grep -P "^SUMMARY\t$1\t" <<<"$out" | cut -f3,4; }

# rec <age-hours> <peer> <service.version> <event_type> <body>: one OTLP line.
rec() {
    local ts=$((NOW - $1 * H))
    jq -cn --arg ts "$ts" --arg peer "$2" --arg ver "$3" --arg et "$4" --arg body "$5" '{resourceLogs:[{
      resource:{attributes:[{key:"service.version",value:{stringValue:$ver}}]},
      scopeLogs:[{logRecords:[{timeUnixNano:$ts,
        attributes:[{key:"event_type",value:{stringValue:$et}},{key:"peer_id",value:{stringValue:$peer}}],
        body:{stringValue:$body}}]}]}]}'
}
gw() { echo "{\"window_secs\":3600,\"gateway_joins\":$1}"; }

# --- main fixture, floor 0.2.160, gateways on 0.2.176 -------------------------
{
    rec 1 "A@5.9.111.215:31337 (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.157":"<5","0.2.158":3,"0.2.160":"<5","0.2.176":40,"older":"<5"},"native":{"0.2.176":6}}')"
    rec 2 "B@5.9.111.215:31338 (@ 0.2)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":2,"0.2.176":10,"newer":7,"unknown":"<5"}}')"
    rec 3 "C@1.2.3.4:5 (@ 0.3)" 0.2.176 join_versions '{"window_secs":3600,"neighbours":{"0.2.150":9}}'
    rec 4 "A@5.9.111.215:31337 (@ 0.1)" 0.2.176 other_event "$(gw '{"legacy_intro":{"0.2.100":999}}')"
    rec 100 "A@5.9.111.215:31337 (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.100":999}}')"
    rec 5 "A@5.9.111.215:31337 (@ 0.1)" 0.2.176 join_versions 'not json'
    echo 'truncated {"join_versions":"gateway_joins","resourceLogs":[{"scopeLogs'
} > "$TMP/log.jsonl"

out=$(bash "$SCRIPT" --since-hours 50 0.2.160 "$TMP/log.jsonl" 2>/dev/null); check "exit status with data" "$?" 0
check "below floor: exact counts plus one small cell, 0.2.160 excluded, older resolved below" \
    "$(summary below_floor_handshakes)" $'min=7\tmax=13'
check "at or above: 0.2.160 small cell, 0.2.176, native, newer" \
    "$(summary at_or_above_handshakes)" $'min=64\tmax=67'
check "older resolved against the reporter version leaves none unresolved" \
    "$(summary unresolved_older_handshakes)" $'min=0\tmax=0'
check "unknown is reported separately" "$(summary unknown_handshakes)" $'min=1\tmax=4'
check "old events, other event types and non-JSON bodies are ignored" "$(grep -c '0.2.100' <<<"$out")" 0
check "the floor itself counts as at or above" "$(awk -F'\t' '$1=="0.2.160"{print $5}' <<<"$out")" at_or_above
check "a truncated line is skipped and counted" \
    "$(grep -P '^SUMMARY\tfloor' <<<"$out" | cut -f5)" skipped_lines=1
check "records without gateway_joins add no cells" "$(grep -P '^SUMMARY\tfloor' <<<"$out" | cut -f3)" cells=10
check "span row is the observed time, not the requested window" \
    "$(grep '^span' <<<"$out" | cut -f4)" records=2
check "one reporter row per gateway" "$(grep -c -P '^[AB]@5\.9\.111\.215' <<<"$out")" 2

out=$(bash "$SCRIPT" --since-hours 50 --reporter @5.9.111.215:31338 0.2.160 "$TMP/log.jsonl" 2>/dev/null)
check "--reporter filters to one gateway" "$(summary below_floor_handshakes)" $'min=2\tmax=2'
out=$(bash "$SCRIPT" 0.2.160 --reporter @9.9.9.9: "$TMP/log.jsonl" 2>/dev/null); rc=$?
check "--reporter matching nothing is no data (exit 3), option after the floor works" "$rc" 3

out=$(bash "$SCRIPT" --since-hours 200 0.2.160 "$TMP/log.jsonl" 2>/dev/null)
check "--since-hours widens the window" "$(summary below_floor_handshakes)" $'min=1006\tmax=1012'
out=$(bash "$SCRIPT" 0.2.160 "$TMP/log.jsonl" --since-hours 2 2>/dev/null)
check "--since-hours accepted after the floor; a record exactly at the cutoff is kept" \
    "$(grep '^span' <<<"$out" | cut -f4)" records=2
out=$(bash "$SCRIPT" 0.2.160 --since-hours 1 "$TMP/log.jsonl" 2>/dev/null)
check "--since-hours 1 keeps only the newest record" "$(grep '^span' <<<"$out" | cut -f4)" records=1

out=$(bash "$SCRIPT" 0.2.160 <"$TMP/log.jsonl" 2>/dev/null)
check "reads stdin" "$(grep -c '^0.2.176' <<<"$out")" 1

# --- no data must not look like zero ------------------------------------------
: > "$TMP/empty.jsonl"
out=$(bash "$SCRIPT" 0.2.160 "$TMP/empty.jsonl" 2>"$TMP/err"); rc=$?
check "empty input exits 3" "$rc" 3
check "empty input says it is not zero" "$(grep -c 'NOT a count of zero' "$TMP/err")" 1
check "no SUMMARY below line on empty input" "$(grep -c 'below_floor_handshakes' <<<"$out")" 0
rec 1 "C@1.2.3.4:5 (@ 0.3)" 0.2.176 join_versions '{"neighbours":{"0.2.150":9}}' > "$TMP/nogw.jsonl"
bash "$SCRIPT" 0.2.160 "$TMP/nogw.jsonl" >/dev/null 2>&1; check "only neighbours records exit 3" "$?" 3

# --- cell validation (forgery) -------------------------------------------------
{
    rec 1 "A@g (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":-50,"0.2.159":1.5,"0.2.161":"many","0.2.162":7,"bogus":3,"0.2.163":"<5"}}')"
} > "$TMP/forged.jsonl"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/forged.jsonl" 2>/dev/null)
check "negative, fractional, text and unparseable cells are rejected and counted" \
    "$(grep -P '^SUMMARY\tfloor' <<<"$out" | cut -f7)" skipped_invalid_cells=4
check "valid cells still counted" "$(summary below_floor_handshakes)" $'min=8\tmax=11'

# --- version ordering is numeric, not textual -----------------------------------
rec 1 "A@g (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.99":5,"0.2.100":5,"0.2.101":5}}')" > "$TMP/order.jsonl"
out=$(bash "$SCRIPT" 0.2.100 "$TMP/order.jsonl" 2>/dev/null)
check "0.2.99 is below floor 0.2.100" "$(summary below_floor_handshakes)" $'min=5\tmax=5'
check "rows are sorted numerically" "$(awk -F'\t' '$5 ~ /below|at_or/ {printf "%s ", $1}' <<<"$out")" "0.2.99 0.2.100 0.2.101 "

# --- cross-series floors ---------------------------------------------------------
rec 1 "A@g (@ 0)" 1.0.3 join_versions "$(gw '{"legacy_intro":{"0.2.157":6,"0.2.170":6,"1.0.3":6,"older":6}}')" > "$TMP/x.jsonl"
out=$(bash "$SCRIPT" 1.0.0 "$TMP/x.jsonl" 2>/dev/null)
check "0.2.x is below a 1.0.0 floor; older (reporter 1.0.3, floor in its window) is below" \
    "$(summary below_floor_handshakes)" $'min=18\tmax=18'
out=$(bash "$SCRIPT" 0.2.160 "$TMP/x.jsonl" 2>/dev/null)
check "floor in an earlier series than the reporter leaves older unresolved" \
    "$(summary unresolved_older_handshakes)" $'min=6\tmax=6'
check "1.0.3 is at or above a 0.2.x floor" "$(summary at_or_above_handshakes)" $'min=12\tmax=12'

# --- older / newer against the reporter's own version -----------------------------
rec 1 "A@g (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"older":6,"newer":"<5"}}')" > "$TMP/on.jsonl"
out=$(bash "$SCRIPT" 0.2.140 "$TMP/on.jsonl" 2>/dev/null)
check "floor below the reporter's exact window leaves older unresolved" \
    "$(summary unresolved_older_handshakes)" $'min=6\tmax=6'
check "newer is at or above a floor at or below the reporter version, '<5' kept" \
    "$(summary at_or_above_handshakes)" $'min=1\tmax=4'
out=$(bash "$SCRIPT" 0.2.180 "$TMP/on.jsonl" 2>/dev/null)
check "newer from a lagging reporter (floor above its version) is unresolved" \
    "$(summary unresolved_newer_handshakes)" $'min=1\tmax=4'
check "older is below a floor above the reporter's window" "$(summary below_floor_handshakes)" $'min=6\tmax=6'
rec 1 "A@g (@ 0)" "?" join_versions "$(gw '{"legacy_intro":{"older":6}}')" > "$TMP/nover.jsonl"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/nover.jsonl" 2>/dev/null)
check "reporter version unknown leaves older unresolved" "$(summary unresolved_older_handshakes)" $'min=6\tmax=6'

# --- several records in one OTLP line, one of them not a join_versions record -----
jq -cn --arg ts "$((NOW - H))" --arg body "$(gw '{"legacy_intro":{"0.2.176":9}}')" '{resourceLogs:[{scopeLogs:[{logRecords:[
  {timeUnixNano:$ts,attributes:[{key:"event_type",value:{stringValue:"connect"}}],body:{stringValue:"{}"}},
  {timeUnixNano:$ts,attributes:[{key:"event_type",value:{stringValue:"join_versions"}},{key:"peer_id",value:{stringValue:"M@g"}}],body:{stringValue:$body}},
  {attributes:[{key:"event_type",value:{stringValue:"join_versions"}}],body:{stringValue:$body}}]}]}]}' > "$TMP/multi.jsonl"
out=$(bash "$SCRIPT" 0.2.160 "$TMP/multi.jsonl" 2>/dev/null)
check "multi-record line: join_versions counted, others ignored" "$(summary at_or_above_handshakes)" $'min=9\tmax=9'
check "a record without a timestamp is skipped and counted" \
    "$(grep -P '^SUMMARY\tfloor' <<<"$out" | cut -f6)" skipped_records_without_timestamp=1

# --- arguments and read errors ----------------------------------------------------
bash "$SCRIPT" 0.2 "$TMP/log.jsonl" >/dev/null 2>&1; check "bad floor is refused" "$?" 2
bash "$SCRIPT" --bogus 0.2.160 >/dev/null 2>&1; check "unknown option is refused" "$?" 2
bash "$SCRIPT" >/dev/null 2>&1; check "missing floor is refused" "$?" 1
bash "$SCRIPT" 0.2.160 "$TMP/does-not-exist" >/dev/null 2>&1
check "a nonexistent file is an error, not no data" "$([[ $? -ne 0 && $? -ne 3 ]] && echo err || echo wrong)" err

if ((FAILURES > 0)); then echo "$FAILURES failure(s)" >&2; exit 1; fi
