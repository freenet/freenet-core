#!/usr/bin/env bash
# Count gateway handshakes by joiner version from the `join_versions` telemetry
# event (#5940), and split them around a proposed minimum compatible version.
# Used by docs/RELEASING.md, "Before raising it".
#
# Usage: gateway_joins_below_floor.sh [options] <floor> [collector-log ...]
#
#   <floor>             proposed min-compatible-version, X.Y.Z
#   collector-log       files read in the order given (default: stdin). Two
#                       formats are accepted, mixed freely: the collector's raw
#                       OTLP batches (`logs*.jsonl`) and the shadow archive's flat
#                       logRecords (`shadow-*.jsonl.gz`; names ending in .gz are
#                       decompressed). Pass files as arguments rather than piping:
#                       a failed read is then an error here, not an empty input.
#                       Gzip input is detected by its first two bytes. The archive
#                       holds join_versions only from the 2026-12-10T19-58-54.655 file
#                       onward, and carries a top-level `resource` (the reporter's
#                       version) only in files extracted after admin 614fdc8
#                       (2026-12-10 23:05 UTC); a record without it has its
#                       older/newer left unresolved.
#   --since-hours N     only events newer than N hours (default: all input)
#   --reporter ADDR     only count events whose reporter address is exactly ADDR
#                       (the text after the `@` in the peer_id, up to the space),
#                       e.g. `--reporter 5.9.111.215:31337`; repeat for several. The
#                       peer_id is self-declared by whoever uploads the event, so this
#                       filter is NOT authentication: it only narrows the input to
#                       the addresses you name, and a forged record claiming one of
#                       them passes unless it duplicates an hour or breaks the emitter's shape.
#   --max-cell N        reject a cell above N handshakes (default 100000 per
#                       version, transport and hour, far above any real gateway)
#   --max-hour-total N  reject a reporter's records for one hour whose cells total
#                       more than N (default 50000; the largest real hour is 1253)
#
# Output is tab-separated: the observed time span, one row per reporter, one
# row per version (handshakes, "<5" cells, largest count the cells could hide),
# then SUMMARY lines. Counts are successful inbound gateway handshakes, not
# distinct nodes. Exit status: 0 with data, 2 for bad arguments, 3 when the
# input holds no gateway_joins cells in the window (no data, NOT "zero peers
# below the floor"), 4 when --reporter is given and the reporters' records are
# not what a gateway emits (duplicate hour, rejected cell, bad timestamp: the
# counts must not be used), other non-zero for read errors. Rejected as not
# producible by the emitter: a transport other than legacy_intro or native, more
# than 67 labels in a transport, a non-canonical label, an exact label outside a
# known reporter's window, a raw record without an X.Y.Z service.version, a reporter
# hour total above --max-hour-total, a timestamp before 2026-11-12 (#6199) or more
# than 5 minutes after the clock (these timestamp checks apply only to records
# inside the --since-hours window). Records with the same address, peer_id, time
# and body (a retried upload, or the same record from a raw log and an archive
# file) count once; an archive record before admin 614fdc8 has no service.version
# ("?"), which matches any version. If two known versions differ, both are kept
# and the hour is a duplicate hour.
#
# Env GATEWAY_JOINS_NOW_NS overrides the clock (tests).
set -euo pipefail

usage() { echo "usage: $0 [--since-hours N] [--reporter ADDR] [--max-cell N] [--max-hour-total N] <floor X.Y.Z> [collector-log ...]" >&2; exit 2; }
since_hours=""
max_cell=100000
# One reporter's total for one hour. The largest real figure seen (every gateway
# record in the archive from 2026-12-10, 64 records) is 1253; the default is about
# 40 times that, far above any real gateway (about 14 handshakes a second,
# sustained). It bounds label multiplication (many labels, each under the per-cell
# cap). It does NOT make a forged record small next to a short window: a forgery
# just under the cap, in an hour no real record covers, can still move the share
# of a window of a few hours a long way (0.9% to 89.6% over two hours in a test).
max_hour_total=50000
reporters=()
positional=()
while (($# > 0)); do
    case "$1" in
        --since-hours) (($# >= 2)) || usage; since_hours="$2"; shift 2 ;;
        --reporter) (($# >= 2)) || usage; reporters+=("${2#@}"); shift 2 ;;
        --max-cell) (($# >= 2)) || usage; max_cell="$2"; shift 2 ;;
        --max-hour-total) (($# >= 2)) || usage; max_hour_total="$2"; shift 2 ;;
        --) shift; positional+=("$@"); break ;;
        --*) echo "unknown option $1" >&2; exit 2 ;;
        *) positional+=("$1"); shift ;;
    esac
done
((${#positional[@]} >= 1)) || usage
floor="${positional[0]}"
files=("${positional[@]:1}")
if ! [[ "$floor" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "floor must be X.Y.Z, got '$floor'" >&2
    exit 2
fi
if [[ -n "$since_hours" && ! "$since_hours" =~ ^[0-9]+$ ]]; then
    echo "--since-hours must be a whole number, got '$since_hours'" >&2
    exit 2
fi
if ! [[ "$max_cell" =~ ^[0-9]+$ && "$max_hour_total" =~ ^[0-9]+$ ]]; then
    echo "--max-cell and --max-hour-total must be whole numbers" >&2
    exit 2
fi
now_ns="${GATEWAY_JOINS_NOW_NS:-$(date +%s)000000000}"
# join_versions shipped in #6199 (2026-11-12); no gateway record is older.
ship_ns=1794441600000000000
cutoff_ns=0
if [[ -n "$since_hours" ]]; then
    cutoff_ns=$((now_ns - since_hours * 3600 * 1000000000))
fi
reporters_json=$(printf '%s\n' "${reporters[@]+"${reporters[@]}"}" | jq -R . | jq -sc 'map(select(. != ""))')

# grep first: the log is far too large to parse with jq in full. grep exits 1
# for "no match", which is data (reported below); 2 or more is a read error.
filter() {
    local rc=0
    grep -a "$1" || rc=$?
    ((rc <= 1)) || exit "$rc"
}

set +e
read_inputs() {
    if ((${#files[@]} == 0)); then cat; return; fi
    local f
    for f in "${files[@]}"; do
        if [[ "$(head -c 2 -- "$f" 2>/dev/null | od -An -tx1 | tr -d ' \n')" == 1f8b ]]; then
            gzip -dc -- "$f" || return 1
        else
            cat -- "$f" || return 1
        fi
    done
}

out=$(read_inputs \
    | filter '"join_versions"' | filter 'gateway_joins' \
    | jq -Rrn --argjson cutoff "$cutoff_ns" --arg floor "$floor" --argjson reporters "$reporters_json" --argjson maxcell "$max_cell" --argjson maxhour "$max_hour_total" --argjson now "$now_ns" --argjson tmin "$ship_ns" '
  def ver: split(".") | map(tonumber);
  def isver: test("^[0-9]+\\.[0-9]+\\.[0-9]+\\z")
    and ((split(".") | map(tonumber | tostring) | join(".")) == .);
  def attr($k): [.attributes | arrays | .[] | objects | select(.key == $k) | .value | objects | .stringValue | strings][0];
  def addr: ((attr("peer_id") // "") | try capture("@(?<a>[^ ]+)").a catch null) // "?";
  def valid_count: type == "number" and . >= 0 and . == floor and . <= $maxcell;
  # Raw collector batches (resourceLogs) and flat archive records (a logRecord
  # with an optional top-level `resource`) both become one logRecord carrying
  # its resource.
  def recs:
    objects
    | ((.resourceLogs | arrays | .[] | objects | (.resource // {}) as $res
         | .scopeLogs | arrays | .[] | objects | .logRecords | arrays | .[] | objects
         | . + {resource: $res, fmt: "raw"}),
       (select((has("resourceLogs") | not) and has("body")) | . + {fmt: "flat"}));
  def own_of: [(.resource | objects | .attributes | arrays | .[] | objects
                | select(.key == "service.version") | .value | objects | .stringValue | strings)][0] // "?";
  def pct(n; d):
    if d == 0 then "n/a"
    else (n * 100000 / d | round / 1000) as $v
         | if $v == 0 and n > 0 then "<0.001%"
           elif $v == 100 and n < d then ">99.999%"
           else "\($v)%" end end;
  # What the emitter can produce: two transports, and, for a reporter whose
  # version is known, exact labels only inside its window (own series, own
  # patch back 31) or in an earlier series (the floor-series window, whose
  # start the log does not carry).
  def transport_ok: . == "legacy_intro" or . == "native";
  def label_ok($o):
    if ($o == null) or (isver | not) then true
    else (ver) as $v
         | if ($v[0] < $o[0]) or ($v[0] == $o[0] and $v[1] < $o[1]) then true
           elif $v[0] == $o[0] and $v[1] == $o[1] then ($v[2] <= $o[2] and $v[2] >= ([$o[2] - 31, 0] | max))
           else false end end;
  # One reporter and clock hour, and what a record adds to its total.
  def rkey: if .addr == "?" then .peer else .addr end;
  def hour: (.t / 3600000000000 | floor);
  def rec_total:
    [.body.gateway_joins | .[]? | objects | .[]? | (if . == "<5" then 4 elif type == "number" and . > 0 then . else 0 end)] | add // 0;
  ($floor | ver) as $F
  | [inputs | (try fromjson catch null)] as $lines
  | ($lines | map(select(. == null)) | length) as $bad_lines
  | [ $lines[] | select(. != null) | recs
      | select(attr("event_type") == "join_versions")
      | {t: (try (.timeUnixNano | tonumber) catch null),
         peer: (attr("peer_id") // "?"),
         addr: addr,
         own: own_of, fmt: .fmt,
         body: ([.body | objects | .stringValue | strings | try fromjson catch null | objects][0])}
      | select(.body != null and ((.body.gateway_joins? // null) | type) == "object") ] as $recs
  | ($recs | map(select((($reporters | length) == 0) or (.addr as $a | any($reporters[]; . == $a))))) as $sel
  | ($sel | map(select($cutoff == 0 or .t == null or .t >= $cutoff))) as $win
  | ($win | map(select(.t != null and .t >= $tmin and .t <= $now + 300000000000))) as $ok_ts
  | (($win | length) - ($ok_ts | length)) as $no_ts
  | ($ok_ts | map(select(if .fmt == "raw" then (.own | isver) else (.own == "?" or (.own | isver)) end))) as $shaped
  | (($ok_ts | length) - ($shaped | length)) as $bad_version
  | ($shaped | group_by([rkey, .peer, .t, .body])
      | map(([.[].own | select(. != "?")] | unique) as $known
            | if ($known | length) <= 1 then [(map(select(.own != "?")) + .)[0]] else . end)
      | flatten(1)) as $dedup
  | ($dedup | group_by([rkey, hour])) as $groups
  | ($groups | map(select(length > 1)) | length) as $dup_hours
  | ($groups | map(select((map(rec_total) | add) > $maxhour))) as $over
  | ((($over | map(length) | add) // 0) + $bad_version) as $bad_shape
  | ($groups | map(select((map(rec_total) | add) <= $maxhour)) | flatten(1)) as $kept
  | ($reporters | map(select(. as $r | ($kept | any(.addr == $r)) | not))) as $unmatched
  | def own_ver: if isver then ver else null end;
    # Resolve a label to below / at_or_above / unresolved for a reporter whose
    # own version is $o (null when unknown). See join_versions.rs: exact labels
    # name the version; `older` is outside every exact window; `newer` is above
    # the reporter.
    def resolve($label; $o):
      if $label == "unknown" then "unknown"
      elif ($label | isver) then (if ($label | ver) < $F then "below" else "at_or_above" end)
      elif $o == null then "unresolved_" + $label
      elif $label == "newer" then (if $F <= $o then "at_or_above" else "unresolved_newer" end)
      elif $label == "older" then
        (($o[2] - 31) as $lo
         | if ($F[0] > $o[0] or ($F[0] == $o[0] and $F[1] > $o[1]))
              or ($F[0] == $o[0] and $F[1] == $o[1] and $F[2] >= ([$lo, 0] | max))
           then "below" else "unresolved_older" end)
      else "unresolved_" + $label end;
  [ $kept[] | .own as $ov | .peer as $pv | .body.gateway_joins | to_entries[]
    | .key as $tk | (if ($tk | transport_ok) and ((.value | type) == "object") and ((.value | length) <= 67) then .value | to_entries[]
       else {key: "?", value: null} end)
    | {label: .key, own: $ov, peer: $pv,
       valid: ((.key | (isver or . == "older" or . == "newer" or . == "unknown"))
               and (.key | label_ok($ov | own_ver))
               and ((.value | valid_count) or .value == "<5")),
       n: (if (.value | valid_count) then .value else 0 end),
       small: (if .value == "<5" then 1 else 0 end)} ] as $cells
  | ($cells | map(select(.valid | not)) | length) as $bad_cells
  | ($cells | map(select(.valid)
        | . + {class: resolve(.label; (.own | own_ver)), max: (.n + 4 * .small)})) as $cs
  | def tot($c; f): [$cs[] | select(.class == $c) | f] | add // 0;
    def lo($c): tot($c; .n + .small);
    def hi($c): tot($c; .max);
    def line($name; $c): "SUMMARY\t\($name)\tmin=\(lo($c))\tmax=\(hi($c))";
    ($kept | map(.t)) as $ts
  | if ($cs | length) == 0 then "NO_DATA\tcells=0\trecords=\($kept | length)\tskipped_lines=\($bad_lines)\tskipped_records_bad_timestamp=\($no_ts)\tskipped_records_bad_shape=\($bad_shape)\tskipped_invalid_cells=\($bad_cells)\tduplicate_reporter_hours=\($dup_hours)"
    else
  "span\t\(($ts | min) / 1e9 | todate)\t\(($ts | max) / 1e9 | todate)\trecords=\($kept | length)",
  "reporter\tservice_version\trecords\tcells",
  ($kept | group_by([.peer, .own])[] | .[0].peer as $p | .[0].own as $o
     | [$p, $o, length, ($cs | map(select(.peer == $p and .own == $o)) | length)] | @tsv),
  "version\thandshakes\tsmall_cells\tmax_handshakes\tclass",
  ($cs | group_by([.label, .class])
     | map({label: .[0].label, class: .[0].class, n: (map(.n) | add), small: (map(.small) | add)})
     | sort_by(if (.label | isver) then [0, (.label | ver), ""] else [1, [], .label] end, .class)[]
     | [.label, .n, .small, (.n + 4 * .small), .class] | @tsv),
  "SUMMARY\tfloor=\($floor)\tcells=\($cs | length)\trecords=\($kept | length)\tskipped_lines=\($bad_lines)\tskipped_records_bad_timestamp=\($no_ts)\tskipped_records_bad_shape=\($bad_shape)\tskipped_invalid_cells=\($bad_cells)\tduplicate_reporter_hours=\($dup_hours)",
  line("below_floor_handshakes"; "below"),
  line("at_or_above_handshakes"; "at_or_above"),
  line("unresolved_older_handshakes"; "unresolved_older"),
  line("unresolved_newer_handshakes"; "unresolved_newer"),
  line("unknown_handshakes"; "unknown"),
  ($unmatched[] | "UNMATCHED_REPORTER\t\(.)"),
  (lo("below") as $al | hi("below") as $ah | (hi("unresolved_older") + hi("unresolved_newer")) as $u
     | lo("at_or_above") as $bl | hi("at_or_above") as $bh
     | "SUMMARY\tbelow_share_of_handshakes\tmin=\(pct($al; $al + $bh + $u))\tmax=\(pct($ah + $u; $ah + $u + $bl))")
    end
')
rc=$?
set -e
if ((rc != 0)); then
    echo "reading or parsing the input failed (status $rc)" >&2
    exit "$rc"
fi
printf '%s\n' "$out"
dups=$(grep -o 'duplicate_reporter_hours=[0-9]*' <<<"$out" | cut -d= -f2 || true)
if [[ -n "$dups" && "$dups" != 0 ]]; then
    echo "warning: $dups reporter-hours have more than one gateway_joins record; a gateway reports once an hour, so check for a forged or duplicated upload (peer_id is self-declared)" >&2
fi
while IFS=$'\t' read -r _ r; do
    echo "warning: no gateway_joins record from --reporter $r" >&2
done < <(grep -P '^UNMATCHED_REPORTER\t' <<<"$out" || true)
# With --reporter the caller is gating on the project gateways' own records, which
# the emitter writes once an hour in a fixed shape. Anything else under their
# address (a second differing record in an hour, a record, cell or timestamp the
# emitter cannot produce) means the figures are not theirs alone: do not exit 0 on
# them. Checked before NO_DATA, so a record whose cells are all rejected is
# reported as an anomaly rather than as an empty window.
if ((${#reporters[@]} > 0)); then
    anomalies=$(grep -P '^(SUMMARY\tfloor=|NO_DATA\t)' <<<"$out" | grep -oE '(skipped_invalid_cells|skipped_records_bad_timestamp|skipped_records_bad_shape|duplicate_reporter_hours)=[0-9]+' | grep -v '=0$' || true)
    if [[ -n "$anomalies" ]]; then
        echo "error: records under the --reporter addresses are not what a gateway emits ($(tr '\n' ' ' <<<"$anomalies")); the counts above must not be used" >&2
        exit 4
    fi
fi
if [[ "$out" == NO_DATA* ]]; then
    echo "no gateway_joins data in the window: this is NOT a count of zero peers below the floor" >&2
    exit 3
fi
