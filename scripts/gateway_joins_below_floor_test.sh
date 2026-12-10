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

check() { # check <desc> <actual> <expected>
    if [[ "$2" == "$3" ]]; then echo "ok   - $1"; else echo "FAIL - $1 (got '$2', expected '$3')" >&2; FAILURES=$((FAILURES + 1)); fi
}

# rec <age-hours> <event_type> <body-json>: one OTLP batch line with one record.
rec() {
    local ts=$((NOW - $1 * 3600 * 1000000000))
    jq -cn --arg ts "$ts" --arg et "$2" --arg body "$3" '{resourceLogs:[{scopeLogs:[{logRecords:[
      {timeUnixNano:$ts, attributes:[{key:"event_type",value:{stringValue:$et}}], body:{stringValue:$body}}]}]}]}'
}

{
    rec 1 join_versions '{"window_secs":3600,"gateway_joins":{"legacy_intro":{"0.2.157":"<5","0.2.158":3,"0.2.160":"<5","0.2.176":40,"older":"<5"},"native":{"0.2.176":6}},"neighbours":{"0.2.150":9}}'
    rec 2 join_versions '{"window_secs":3600,"gateway_joins":{"legacy_intro":{"0.2.158":2,"0.2.176":10,"newer":7,"unknown":"<5"}}}'
    rec 3 join_versions '{"window_secs":3600,"neighbours":{"0.2.150":9}}'
    rec 4 other_event '{"gateway_joins":{"legacy_intro":{"0.2.100":999}}}'
    rec 100 join_versions '{"gateway_joins":{"legacy_intro":{"0.2.100":999}}}'
    rec 5 join_versions 'not json'
} > "$TMP/log.jsonl"

out=$(bash "$SCRIPT" 0.2.160 "$TMP/log.jsonl"); check "exit status" "$?" 0
check "below floor: exact counts plus one small cell, 0.2.160 excluded" \
    "$(grep -P '^SUMMARY\tbelow_floor' <<<"$out" | cut -f3,4)" $'min=6\tmax=9'
check "at or above: 0.2.160 small cell, 0.2.176 and native" \
    "$(grep -P '^SUMMARY\tat_or_above' <<<"$out" | cut -f3,4)" $'min=57\tmax=60'
check "older is reported separately, not as below" \
    "$(grep -P '^SUMMARY\tolder' <<<"$out" | cut -f3,4)" $'min=1\tmax=4'
check "unknown is reported separately" \
    "$(grep -P '^SUMMARY\tunknown' <<<"$out" | cut -f3,4)" $'min=1\tmax=4'
check "newer is reported separately" \
    "$(grep -P '^SUMMARY\tnewer' <<<"$out" | cut -f3,4)" $'min=7\tmax=7'
check "old events, other event types and non-JSON bodies are ignored" \
    "$(grep -c '0.2.100' <<<"$out")" 0
check "the floor itself counts as at or above" \
    "$(awk -F'\t' '$1=="0.2.160"{print $5}' <<<"$out")" at_or_above
check "records without gateway_joins add no cells" \
    "$(grep -P '^SUMMARY\tfloor' <<<"$out" | cut -f4)" gateway_join_cells=10

out=$(bash "$SCRIPT" --since-hours 200 0.2.160 "$TMP/log.jsonl")
check "--since-hours widens the window" \
    "$(grep -P '^SUMMARY\tbelow_floor' <<<"$out" | cut -f3)" min=1005

out=$(bash "$SCRIPT" 0.2.160 <"$TMP/log.jsonl")
check "reads stdin" "$(grep -c '^0.2.176' <<<"$out")" 1

: > "$TMP/empty.jsonl"
out=$(bash "$SCRIPT" 0.2.160 "$TMP/empty.jsonl"); check "empty input succeeds" "$?" 0
check "empty input reports zero cells" "$(grep -P '^SUMMARY\tfloor' <<<"$out" | cut -f4)" gateway_join_cells=0

bash "$SCRIPT" 0.2 "$TMP/log.jsonl" >/dev/null 2>&1; check "bad floor is refused" "$?" 2
bash "$SCRIPT" >/dev/null 2>&1; check "missing floor is refused" "$?" 1

if ((FAILURES > 0)); then echo "$FAILURES failure(s)" >&2; exit 1; fi
