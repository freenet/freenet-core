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
sfield() { grep -P '^(SUMMARY\tfloor=|NO_DATA\t)' <<<"$out" | tr '\t' '\n' | grep "^$1="; }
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
# flat <age-hours> <addr> <service.version or ""> <body>: one flat logRecord.
flat() {
    local ts=$((NOW - $1 * H))
    jq -cn --arg ts "$ts" --arg peer "X@$2 (@ 0.5)" --arg ver "$3" --arg body "$4" '
      {timeUnixNano:$ts, body:{stringValue:$body},
       attributes:[{key:"peer_id",value:{stringValue:$peer}},{key:"event_type",value:{stringValue:"join_versions"}}]}
      + (if $ver == "" then {} else {resource:{attributes:[{key:"service.version",value:{stringValue:$ver}}]}} end)'
}
gw() { echo "{\"window_secs\":3600,\"gateway_joins\":$1}"; }

# --- main fixture, floor 0.2.160, gateways on 0.2.176 -------------------------
{
    rec 1 "A@5.9.111.215:31337 (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.157":"<5","0.2.158":3,"0.2.160":"<5","0.2.176":40,"older":"<5"},"native":{"0.2.176":6}}')"
    rec 2 "B@5.9.111.215:31338 (@ 0.2)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":2,"0.2.176":10,"newer":7,"unknown":"<5"}}')"
    rec 3 "C@1.2.3.4:5 (@ 0.3)" 0.2.176 join_versions '{"window_secs":3600,"neighbours":{"0.2.150":9}}'
    rec 4 "A@5.9.111.215:31337 (@ 0.1)" 0.2.176 other_event "$(gw '{"legacy_intro":{"0.2.150":999}}')"
    rec 100 "A@5.9.111.215:31337 (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.150":999}}')"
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
check "below share is stated as a min and a max" "$(summary below_share_of_handshakes)" $'min=9.459%\tmax=16.883%'
check "unknown is reported separately" "$(summary unknown_handshakes)" $'min=1\tmax=4'
check "old events, other event types and non-JSON bodies are ignored" "$(grep -c '0.2.150' <<<"$out")" 0
check "the floor itself counts as at or above" "$(awk -F'\t' '$1=="0.2.160"{print $5}' <<<"$out")" at_or_above
check "a truncated line is skipped and counted" \
    "$(sfield skipped_lines)" skipped_lines=1
check "records without gateway_joins add no cells" "$(sfield cells)" cells=10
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
    "$(sfield skipped_invalid_cells)" skipped_invalid_cells=4
check "valid cells still counted" "$(summary below_floor_handshakes)" $'min=8\tmax=11'

# --- version ordering is numeric, not textual -----------------------------------
flat 1 "g:1" "" "$(gw '{"legacy_intro":{"0.2.99":5,"0.2.100":5,"0.2.101":5}}')" > "$TMP/order.jsonl"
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
flat 1 "g:1" "" "$(gw '{"legacy_intro":{"older":6}}')" > "$TMP/nover.jsonl"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/nover.jsonl" 2>/dev/null)
check "reporter version unknown leaves older unresolved" "$(summary unresolved_older_handshakes)" $'min=6\tmax=6'

# --- several records in one OTLP line, one of them not a join_versions record -----
jq -cn --arg ts "$((NOW - H))" --arg body "$(gw '{"legacy_intro":{"0.2.176":9}}')" '{resourceLogs:[{resource:{attributes:[{key:"service.version",value:{stringValue:"0.2.176"}}]},scopeLogs:[{logRecords:[
  {timeUnixNano:$ts,attributes:[{key:"event_type",value:{stringValue:"connect"}}],body:{stringValue:"{}"}},
  {timeUnixNano:$ts,attributes:[{key:"event_type",value:{stringValue:"join_versions"}},{key:"peer_id",value:{stringValue:"M@g"}}],body:{stringValue:$body}},
  {attributes:[{key:"event_type",value:{stringValue:"join_versions"}}],body:{stringValue:$body}}]}]}]}' > "$TMP/multi.jsonl"
out=$(bash "$SCRIPT" 0.2.160 "$TMP/multi.jsonl" 2>/dev/null)
check "multi-record line: join_versions counted, others ignored" "$(summary at_or_above_handshakes)" $'min=9\tmax=9'
check "a record without a timestamp is skipped and counted" \
    "$(sfield skipped_records_bad_timestamp)" skipped_records_bad_timestamp=1

# --- records the emitter cannot produce ------------------------------------------------
{
    rec 1 "A@5.9.111.215:31337 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":6,"0.2.100":50,"0.2.177":50},"bogus":{"0.2.158":500},"native":{"0.2.158":true},"x":true}')"
} > "$TMP/forge.jsonl"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/forge.jsonl" 2>/dev/null); rc=$?
check "unknown transports, non-object transports, labels outside the reporter window are rejected" \
    "$(sfield skipped_invalid_cells)" skipped_invalid_cells=5
check "only the real cell is counted" "$(summary below_floor_handshakes)" $'min=6\tmax=6'
check "without --reporter anomalies are warnings only (exit 0)" "$rc" 0
bash "$SCRIPT" --reporter 5.9.111.215:31337 0.2.170 "$TMP/forge.jsonl" >/dev/null 2>"$TMP/err"; rc=$?
check "with --reporter the same input exits 4" "$rc" 4
check "and says the counts must not be used" "$(grep -c 'must not be used' "$TMP/err")" 1
bash "$SCRIPT" --reporter 5.9.111.215:31337 0.2.160 "$TMP/log.jsonl" --since-hours 50 >/dev/null 2>&1; rc=$?
check "with --reporter a clean run exits 0" "$rc" 0
bash "$SCRIPT" --reporter 5.9.111.215:31337 --reporter 9.9.9.9:1 --since-hours 50 0.2.160 "$TMP/log.jsonl" >/dev/null 2>"$TMP/err"
check "a --reporter that matched nothing is warned about" "$(grep -c 'no gateway_joins record from --reporter 9.9.9.9:1' "$TMP/err")" 1
{
    rec -10 "A@5.9.111.215:31337 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":40}}')"
    jq -cn --arg b "$(gw '{"legacy_intro":{"0.2.158":9}}')" '{resourceLogs:[{scopeLogs:[{logRecords:[
      {timeUnixNano:"-5",attributes:[{key:"event_type",value:{stringValue:"join_versions"}}],body:{stringValue:$b}},
      {timeUnixNano:"nan",attributes:[{key:"event_type",value:{stringValue:"join_versions"}}],body:{stringValue:$b}},
      {timeUnixNano:"99999999999999999999999",attributes:[{key:"event_type",value:{stringValue:"join_versions"}}],body:{stringValue:$b}}]}]}]}'
    rec 1 "A@5.9.111.215:31337 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":6}}')"
} > "$TMP/ts.jsonl"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/ts.jsonl" 2>/dev/null); rc=$?
check "future, negative, nan and absurd timestamps are skipped and counted, run survives" "$rc" 0
check "four bad timestamps counted" "$(sfield skipped_records_bad_timestamp)" skipped_records_bad_timestamp=4
check "only the sane record is counted" "$(summary below_floor_handshakes)" $'min=6\tmax=6'
# Records with no @ in the peer_id share the "?" address; they are not duplicate hours.
{
    rec 1 "nopeer-a" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":6}}')"
    rec 1 "nopeer-b" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":6}}')"
} > "$TMP/noat.jsonl"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/noat.jsonl" 2>/dev/null)
check "records without an address are not duplicate hours" \
    "$(sfield duplicate_reporter_hours)" duplicate_reporter_hours=0
# The share never prints as 0% when something is below the floor.
rec 1 "A@g:1 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":"<5","0.2.176":100000,"0.2.175":100000}}')" > "$TMP/tiny.jsonl"
out=$(bash "$SCRIPT" --max-hour-total 1000000 0.2.170 "$TMP/tiny.jsonl" 2>/dev/null)
check "a tiny non-zero share is not printed as 0%" "$(summary below_share_of_handshakes | cut -f1)" "min=<0.001%"

# --- round 4: records the emitter cannot produce, retries ----------------------------
GWADDR=5.9.111.215:31337
many() { # many <count> <first-patch> <value> [prefix]: a transport object with count labels
    jq -cn --argjson n "$1" --argjson p "$2" --argjson v "$3" --arg pre "${4:-0.2.}" \
        '[range($n)] | map({key: ($pre + (($p + .) | tostring)), value: $v}) | from_entries'
}
gate() { # gate <file> [floor]: run with --reporter on the project gateway, keep out and rc
    out=$(bash "$SCRIPT" --reporter "$GWADDR" "${2:-0.2.170}" "$1" 2>"$TMP/err"); rc=$?
}
# A raw record with no usable service.version (forge_noversion / forge_badver).
jq -cn --arg ts "$((NOW - H))" --arg body "$(gw "{\"legacy_intro\":$(many 3 150 10)}")" '{resourceLogs:[{
  resource:{attributes:[{key:"service.name",value:{stringValue:"freenet-peer"}}]},
  scopeLogs:[{logRecords:[{timeUnixNano:$ts,attributes:[{key:"event_type",value:{stringValue:"join_versions"}},
    {key:"peer_id",value:{stringValue:"zz@5.9.111.215:31337 (@ 0.9)"}}],body:{stringValue:$body}}]}]}]}' > "$TMP/noversion.jsonl"
gate "$TMP/noversion.jsonl"
check "raw record without service.version is rejected and the gate exits 4 (not 3)" "$rc" 4
check "and counted as a bad-shape record" "$(sfield skipped_records_bad_shape)" skipped_records_bad_shape=1
sed 's/"stringValue":"freenet-peer"/"stringValue":"x"/; s/"key":"service.name"/"key":"service.version"/; s/"value":{"stringValue":"x"}/"value":{"stringValue":"0.2.176-x"}/' "$TMP/noversion.jsonl" > "$TMP/badver.jsonl"
gate "$TMP/badver.jsonl"
check "a service.version that is not X.Y.Z is rejected" "$(sfield skipped_records_bad_shape)" skipped_records_bad_shape=1
# The same record, flat (archive format): a missing version is allowed there.
flat 1 "$GWADDR" "" "$(gw "{\"legacy_intro\":$(many 3 150 100)}")" > "$TMP/flatnov.jsonl"
gate "$TMP/flatnov.jsonl"
check "a flat record may lack the version" "$rc" 0

# Non-canonical labels (forge_lz): leading zeros, so many labels name one version.
rec 1 "zz@$GWADDR (@ 0.9)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.0176":10,"0.2.00176":10,"0.2.176":10}}')" > "$TMP/lz.jsonl"
gate "$TMP/lz.jsonl"
check "leading-zero labels are rejected as invalid cells" "$(sfield skipped_invalid_cells)" skipped_invalid_cells=2
check "and the gate exits 4" "$rc" 4
rec 1 "zz@$GWADDR (@ 0.9)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.150\n":10}}')" > "$TMP/nl.jsonl"
gate "$TMP/nl.jsonl"
check "a label with a trailing newline is rejected, not accepted by a $ anchor" "$rc" 4
# More than 67 labels in a transport cannot come from the emitter.
rec 1 "zz@$GWADDR (@ 0.9)" 0.2.176 join_versions "$(gw "{\"legacy_intro\":$(many 68 1 1 0.1.)}")" > "$TMP/many.jsonl"
gate "$TMP/many.jsonl"
check "a transport with 68 labels is rejected" "$rc" 4
rec 1 "zz@$GWADDR (@ 0.9)" 0.2.176 join_versions "$(gw "{\"legacy_intro\":$(many 67 1 1 0.1.)}")" > "$TMP/many67.jsonl"
gate "$TMP/many67.jsonl"
check "67 labels are accepted" "$rc" 0

# Per-reporter-hour total (the cap that bounds every label-multiplication variant).
rec 1 "zz@$GWADDR (@ 0.9)" 0.2.176 join_versions "$(gw "{\"legacy_intro\":$(many 30 146 6000)}")" > "$TMP/total.jsonl"
gate "$TMP/total.jsonl"
check "a record whose cells total over the hour cap is rejected" "$(sfield skipped_records_bad_shape)" skipped_records_bad_shape=1
check "and the gate exits 4" "$rc" 4
bash "$SCRIPT" 0.2.170 "$TMP/total.jsonl" >/dev/null 2>&1
check "and none of its cells are counted (no data, exit 3)" "$?" 3
out=$(bash "$SCRIPT" --reporter "$GWADDR" --max-hour-total 1000000 0.2.170 "$TMP/total.jsonl" 2>/dev/null); rc=$?
check "--max-hour-total raises the cap" "$rc" 0
rec 1 "zz@$GWADDR (@ 0.9)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.176":1300,"0.2.175":1253}}')" > "$TMP/real.jsonl"
gate "$TMP/real.jsonl"
check "a total near the largest real gateway hour (1253) is accepted" "$rc" 0

# Timestamps below the join_versions ship date (#6199).
rec 2000 "zz@$GWADDR (@ 0.9)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.176":10}}')" > "$TMP/early.jsonl"
gate "$TMP/early.jsonl"
check "a record dated before join_versions shipped is rejected" "$(sfield skipped_records_bad_timestamp)" skipped_records_bad_timestamp=1

# Retried batches: byte-identical records are one record (retry_dup).
{
    rec 1 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":6,"0.2.176":40}}')"
    rec 1 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":6,"0.2.176":40}}')"
} > "$TMP/retry.jsonl"
gate "$TMP/retry.jsonl" 0.2.160
check "an identical retried record is not an anomaly" "$rc" 0
check "and is counted once" "$(summary at_or_above_handshakes)" $'min=40\tmax=40'
check "no duplicate hour is reported for it" "$(sfield duplicate_reporter_hours)" duplicate_reporter_hours=0
{
    rec 1 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.176":40}}')"
    rec 1 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.176":41}}')"
} > "$TMP/differ.jsonl"
gate "$TMP/differ.jsonl" 0.2.160
check "two different records in one hour still exit 4" "$rc" 4

# --reporter with every cell rejected is an anomaly (4), not an empty window (3).
rec 1 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.0158":6}}')" > "$TMP/allbad.jsonl"
gate "$TMP/allbad.jsonl" 0.2.160
check "all cells invalid with --reporter exits 4" "$rc" 4
bash "$SCRIPT" 0.2.160 "$TMP/allbad.jsonl" >/dev/null 2>&1; check "all cells invalid without --reporter is no data (3)" "$?" 3

# A share just under 100% is not printed as 100%.
rec 1 "A@g:1 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":5000000,"0.2.176":"<5"}}')" > "$TMP/near.jsonl"
out=$(bash "$SCRIPT" --max-cell 10000000 --max-hour-total 100000000 0.2.170 "$TMP/near.jsonl" 2>/dev/null)
check "a share just under 100% is not printed as 100%" "$(summary below_share_of_handshakes | cut -f2)" "max=>99.999%"

# --- round 5 ---------------------------------------------------------------------------
# An out-of-window malformed record must not make a clean window an anomaly.
{
    rec 100 "A@$GWADDR (@ 0.1)" "?" join_versions "$(gw '{"legacy_intro":{"0.2.176":9}}')"
    rec -10 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.176":9}}')"
    jq -cn --arg b "$(gw '{"legacy_intro":{"0.2.176":9}}')" '{resourceLogs:[{scopeLogs:[{logRecords:[
      {attributes:[{key:"event_type",value:{stringValue:"join_versions"}},{key:"peer_id",value:{stringValue:"A@5.9.111.215:31337 (@ 0.1)"}}],body:{stringValue:$b}}]}]}]}'
    rec 1 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.160":6}}')"
} > "$TMP/oow.jsonl"
out=$(bash "$SCRIPT" --reporter "$GWADDR" --since-hours 5 0.2.170 "$TMP/oow.jsonl" 2>/dev/null); rc=$?
check "future-dated and timestamp-less records are anomalies whatever the window (4)" "$rc" 4
rec 100 "A@$GWADDR (@ 0.1)" "?" join_versions "$(gw '{"legacy_intro":{"0.2.176":9}}')" > "$TMP/oow2.jsonl"
rec 1 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.160":6}}')" >> "$TMP/oow2.jsonl"
out=$(bash "$SCRIPT" --reporter "$GWADDR" --since-hours 5 0.2.170 "$TMP/oow2.jsonl" 2>/dev/null); rc=$?
check "an old malformed record outside the window: exit 0" "$rc" 0
check "and it is not counted as bad shape" "$(sfield skipped_records_bad_shape)" skipped_records_bad_shape=0
bash "$SCRIPT" --reporter "$GWADDR" 0.2.170 "$TMP/oow2.jsonl" >/dev/null 2>&1; rc=$?
check "the same file with no window cutoff is an anomaly (4)" "$rc" 4

# Records that differ only in peer_id or service.version are not merged by the dedupe.
{
    rec 1 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.176":40}}')"
    rec 1 "A@$GWADDR (@ 0.2)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.176":40}}')"
} > "$TMP/dpeer.jsonl"
gate "$TMP/dpeer.jsonl" 0.2.160
check "records differing only in peer_id are a duplicate hour (4), not silently merged" "$rc" 4
{
    rec 1 "A@$GWADDR (@ 0.1)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.176":40}}')"
    rec 1 "A@$GWADDR (@ 0.1)" 0.2.175 join_versions "$(gw '{"legacy_intro":{"0.2.176":40}}')"
} > "$TMP/dver.jsonl"
gate "$TMP/dver.jsonl" 0.2.160
check "records differing only in service.version are a duplicate hour (4)" "$rc" 4

# The same record from a raw log and from an early archive file (no resource, own "?")
# is one record, not a duplicate hour.
{
    rec 1 "X@$GWADDR (@ 0.5)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.176":40}}')"
    flat 1 "$GWADDR" "" "$(gw '{"legacy_intro":{"0.2.176":40}}')"
} > "$TMP/ov.jsonl"
gate "$TMP/ov.jsonl" 0.2.160
check "raw + early flat copy of one record is not a duplicate hour (0)" "$rc" 0
check "and counts once" "$(sfield records)" records=1
# --- arguments and read errors ----------------------------------------------------
bash "$SCRIPT" 0.2 "$TMP/log.jsonl" >/dev/null 2>&1; check "bad floor is refused" "$?" 2
bash "$SCRIPT" --bogus 0.2.160 >/dev/null 2>&1; check "unknown option is refused" "$?" 2
bash "$SCRIPT" >/dev/null 2>&1; check "missing floor is refused with 2" "$?" 2
bash "$SCRIPT" 0.2.160 --reporter >/dev/null 2>&1; check "an option without a value is refused with 2" "$?" 2
bash "$SCRIPT" --max-cell x 0.2.160 >/dev/null 2>&1; check "bad --max-cell is refused with 2" "$?" 2
bash "$SCRIPT" 0.2.160 "$TMP/does-not-exist" >/dev/null 2>&1; rc=$?
check "a nonexistent file is an error other than 3" "$([[ $rc -ne 0 && $rc -ne 3 ]] && echo err || echo "rc=$rc")" err

# --- flat archive records (shadow archive) ---------------------------------------
{
    flat 1 5.9.111.215:31337 0.2.176 "$(gw '{"legacy_intro":{"0.2.158":6,"older":6,"newer":6}}')"
    flat 2 5.9.111.215:31338 "" "$(gw '{"legacy_intro":{"0.2.158":6,"older":6,"newer":6}}')"
} > "$TMP/flat.jsonl"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/flat.jsonl" 2>/dev/null); rc=$?
check "flat records are read" "$rc" 0
check "flat record with a resource resolves older (below) and newer (at or above)" \
    "$(summary below_floor_handshakes)" $'min=18\tmax=18'
check "flat record without a resource leaves older and newer unresolved" \
    "$(summary unresolved_older_handshakes)" $'min=6\tmax=6'
check "flat record without a resource: newer unresolved" "$(summary unresolved_newer_handshakes)" $'min=6\tmax=6'
check "service version shown for the flat reporter" \
    "$(awk -F'\t' '/^X@5.9.111.215:31337/{print $2}' <<<"$out")" 0.2.176
gzip -c "$TMP/flat.jsonl" > "$TMP/flat.jsonl.gz"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/flat.jsonl.gz" "$TMP/log.jsonl" 2>/dev/null)
check "a .gz archive file and a raw log can be mixed (records from both)" "$(grep '^span' <<<"$out" | cut -f4)" records=5
cp "$TMP/flat.jsonl.gz" "$TMP/flat-no-extension"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/flat-no-extension" 2>/dev/null)
check "gzip is detected by its magic bytes, not the file name" "$(summary below_floor_handshakes)" $'min=18\tmax=18'
cp "$TMP/flat.jsonl" "$TMP/plain.jsonl.gz"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/plain.jsonl.gz" 2>/dev/null)
check "a plain file named .gz is read as plain" "$(summary below_floor_handshakes)" $'min=18\tmax=18'

# --- reporter filter is an exact address match -------------------------------------
{
    flat 1 5.9.111.215:31337 0.2.176 "$(gw '{"legacy_intro":{"0.2.158":6}}')"
    flat 1 5.9.111.215:313370 0.2.176 "$(gw '{"legacy_intro":{"0.2.158":100}}')"
    flat 1 "evil@5.9.111.215:31337.example:1" 0.2.176 "$(gw '{"legacy_intro":{"0.2.158":1000}}')"
} > "$TMP/exact.jsonl"
out=$(bash "$SCRIPT" --reporter 5.9.111.215:31337 0.2.170 "$TMP/exact.jsonl" 2>/dev/null)
check "--reporter matches the address exactly, not as a prefix or substring" \
    "$(summary below_floor_handshakes)" $'min=6\tmax=6'

# --- plausibility cap and duplicate hours ---------------------------------------------
rec 1 "A@g:1 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.159":100001,"0.2.160":7}}')" > "$TMP/cap.jsonl"
out=$(bash "$SCRIPT" --max-hour-total 1000000 0.2.170 "$TMP/cap.jsonl" 2>/dev/null)
check "an over-cap cell is rejected" "$(sfield skipped_invalid_cells)" skipped_invalid_cells=1
out=$(bash "$SCRIPT" --max-cell 5 --max-hour-total 1000000 0.2.170 "$TMP/cap.jsonl" 2>/dev/null); rc=$?
check "--max-cell lowers the cap (all cells rejected is no data)" "$rc" 3
{
    rec 1 "A@5.9.111.215:31337 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":6}}')"
    rec 1 "A@5.9.111.215:31337 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"0.2.158":7}}')"
} > "$TMP/dup.jsonl"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/dup.jsonl" 2>"$TMP/err")
check "two records from one reporter in one hour are counted as a duplicate hour" \
    "$(sfield duplicate_reporter_hours)" duplicate_reporter_hours=1
check "and warned about on stderr" "$(grep -c '^warning:' "$TMP/err")" 1
out=$(bash "$SCRIPT" --reporter 5.9.111.215:31337 0.2.170 "$TMP/dup.jsonl" 2>/dev/null); rc=$?
check "with --reporter a duplicate hour exits 4" "$rc" 4

# --- malformed uploader records do not abort the run ----------------------------------
{
    echo '{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"1","attributes":[5,{"key":"event_type","value":"join_versions"}],"body":"gateway_joins join_versions"}]}]}]}'
    echo '{"body":{"stringValue":"{\"gateway_joins\":{\"legacy_intro\":5,\"native\":{\"0.2.158\":6}}}"},"attributes":[{"key":"event_type","value":{"stringValue":"join_versions"}}],"timeUnixNano":"'"$((NOW - H))"'"}'
} > "$TMP/mal.jsonl"
out=$(bash "$SCRIPT" 0.2.170 "$TMP/mal.jsonl" 2>/dev/null); rc=$?
check "malformed attributes and values do not abort" "$rc" 0
check "a non-object transport is counted as an invalid cell" \
    "$(sfield skipped_invalid_cells)" skipped_invalid_cells=1

# --- older/newer boundaries against the reporter's own version ------------------------
# reporter 0.2.176: its window is 0.2.145 ..= 0.2.176 (EXACT_WINDOW 32).
rec 1 "A@g:1 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"older":6}}')" > "$TMP/b.jsonl"
out=$(bash "$SCRIPT" 0.2.145 "$TMP/b.jsonl" 2>/dev/null)
check "floor == own-31 (window start): older is below" "$(summary below_floor_handshakes)" $'min=6\tmax=6'
out=$(bash "$SCRIPT" 0.2.144 "$TMP/b.jsonl" 2>/dev/null)
check "floor == own-32: older is unresolved" "$(summary unresolved_older_handshakes)" $'min=6\tmax=6'
rec 1 "A@g:1 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"newer":6}}')" > "$TMP/n.jsonl"
out=$(bash "$SCRIPT" 0.2.176 "$TMP/n.jsonl" 2>/dev/null)
check "floor == own version: newer is at or above" "$(summary at_or_above_handshakes)" $'min=6\tmax=6'
out=$(bash "$SCRIPT" 0.2.177 "$TMP/n.jsonl" 2>/dev/null)
check "floor == own+1: newer is unresolved" "$(summary unresolved_newer_handshakes)" $'min=6\tmax=6'
# Two reporters on different versions emit older and classify differently.
{
    rec 1 "A@g:1 (@ 0)" 0.2.176 join_versions "$(gw '{"legacy_intro":{"older":6}}')"
    rec 1 "B@g:2 (@ 0)" 0.2.150 join_versions "$(gw '{"legacy_intro":{"older":3}}')"
} > "$TMP/two.jsonl"
out=$(bash "$SCRIPT" 0.2.140 "$TMP/two.jsonl" 2>/dev/null)
check "older from the 0.2.176 reporter is unresolved, from the 0.2.150 reporter is below" \
    "$(summary below_floor_handshakes)|$(summary unresolved_older_handshakes)" $'min=3\tmax=3|min=6\tmax=6'

if ((FAILURES > 0)); then echo "$FAILURES failure(s)" >&2; exit 1; fi
