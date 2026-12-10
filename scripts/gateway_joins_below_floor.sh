#!/usr/bin/env bash
# Count gateway handshakes by joiner version from the `join_versions` telemetry
# event (#5940), and split them around a proposed minimum compatible version.
# Used by docs/RELEASING.md, "Before raising it".
#
# Usage: gateway_joins_below_floor.sh [options] <floor> [collector-log ...]
#
#   <floor>             proposed min-compatible-version, X.Y.Z
#   collector-log       OTLP JSON Lines files written by the telemetry collector
#                       (default: stdin), e.g. `sudo cat /mnt/media/freenet-telemetry/logs-*.jsonl`
#   --since-hours N     only events newer than N hours (default: all input)
#   --reporter TEXT     only count events whose peer_id contains TEXT; repeat for
#                       several. Use the project gateways' addresses, e.g.
#                       `--reporter @5.9.111.215:31337`: any node can upload a
#                       `join_versions` event, so without this filter the
#                       counts include whoever chose to report.
#
# Output is tab-separated: the observed time span, one row per reporter, one
# row per version (handshakes, "<5" cells, largest count the cells could hide),
# then SUMMARY lines. Counts are successful inbound gateway handshakes, not
# distinct nodes. Exit status: 0 with data, 2 for bad arguments, 3 when the
# input holds no gateway_joins cells in the window (no data, NOT "zero peers
# below the floor"), other non-zero for read errors.
#
# Env GATEWAY_JOINS_NOW_NS overrides the clock (tests).
set -euo pipefail

since_hours=""
reporters=()
positional=()
while (($# > 0)); do
    case "$1" in
        --since-hours) since_hours="${2:?--since-hours needs a number}"; shift 2 ;;
        --reporter) reporters+=("${2:?--reporter needs text}"); shift 2 ;;
        --) shift; positional+=("$@"); break ;;
        --*) echo "unknown option $1" >&2; exit 2 ;;
        *) positional+=("$1"); shift ;;
    esac
done
floor="${positional[0]:?usage: $0 [--since-hours N] [--reporter TEXT] <floor X.Y.Z> [collector-log ...]}"
files=("${positional[@]:1}")
if ! [[ "$floor" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "floor must be X.Y.Z, got '$floor'" >&2
    exit 2
fi
if [[ -n "$since_hours" && ! "$since_hours" =~ ^[0-9]+$ ]]; then
    echo "--since-hours must be a whole number, got '$since_hours'" >&2
    exit 2
fi
now_ns="${GATEWAY_JOINS_NOW_NS:-$(date +%s)000000000}"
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
out=$({ if ((${#files[@]} > 0)); then cat -- "${files[@]}"; else cat; fi; } \
    | filter '"join_versions"' | filter 'gateway_joins' \
    | jq -Rrn --argjson cutoff "$cutoff_ns" --arg floor "$floor" --argjson reporters "$reporters_json" '
  def ver: split(".") | map(tonumber);
  def isver: test("^[0-9]+\\.[0-9]+\\.[0-9]+$");
  def attr($k): [.attributes[]? | select(.key == $k) | .value.stringValue][0];
  def valid_count: type == "number" and . >= 0 and . == floor;
  def pct(n; d): if d == 0 then "n/a" else "\(n * 1000 / d | round / 10)%" end;
  ($floor | ver) as $F
  | [inputs | (try fromjson catch null)] as $lines
  | ($lines | map(select(. == null)) | length) as $bad_lines
  | [ $lines[] | select(. != null) | .resourceLogs[]? | (.resource.attributes // []) as $ra
      | .scopeLogs[]?.logRecords[]?
      | select(attr("event_type") == "join_versions")
      | {t: (try (.timeUnixNano | tonumber) catch null),
         peer: (attr("peer_id") // "?"),
         own: ([$ra[]? | select(.key == "service.version") | .value.stringValue][0] // "?"),
         body: (.body.stringValue? | try fromjson catch null)}
      | select(.body != null and ((.body.gateway_joins? // null) | type) == "object") ] as $recs
  | ($recs | map(select(.t == null)) | length) as $no_ts
  | ($recs | map(select(.t != null and .t >= $cutoff
        and (($reporters | length) == 0 or (.peer as $p | any($reporters[]; . as $r | $p | contains($r))))))) as $kept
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
  [ $kept[] | .own as $ov | .body.gateway_joins | to_entries[] | select(.value | type == "object")
    | .value | to_entries[]
    | {label: .key, own: $ov,
       valid: ((.key | (isver or . == "older" or . == "newer" or . == "unknown"))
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
  | if ($cs | length) == 0 then "NO_DATA\tcells=0\tkept_records=\($kept | length)\trecords_without_timestamp=\($no_ts)\tunparseable_lines=\($bad_lines)\tinvalid_cells=\($bad_cells)"
    else
  "span\t\(($ts | min) / 1e9 | todate)\t\(($ts | max) / 1e9 | todate)\trecords=\($kept | length)",
  "reporter\tservice_version\trecords\tcells",
  ($kept | group_by([.peer, .own])[] | [.[0].peer, .[0].own, length, (map(.body.gateway_joins | [.[] | length] | add) | add)] | @tsv),
  "version\thandshakes\tsmall_cells\tmax_handshakes\tclass",
  ($cs | group_by([.label, .class])
     | map({label: .[0].label, class: .[0].class, n: (map(.n) | add), small: (map(.small) | add)})
     | sort_by(if (.label | isver) then [0, (.label | ver), ""] else [1, [], .label] end, .class)[]
     | [.label, .n, .small, (.n + 4 * .small), .class] | @tsv),
  "SUMMARY\tfloor=\($floor)\tcells=\($cs | length)\trecords=\($kept | length)\tskipped_lines=\($bad_lines)\tskipped_records_without_timestamp=\($no_ts)\tskipped_invalid_cells=\($bad_cells)",
  line("below_floor_handshakes"; "below"),
  line("at_or_above_handshakes"; "at_or_above"),
  line("unresolved_older_handshakes"; "unresolved_older"),
  line("unresolved_newer_handshakes"; "unresolved_newer"),
  line("unknown_handshakes"; "unknown"),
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
if [[ "$out" == NO_DATA* ]]; then
    echo "no gateway_joins data in the window: this is NOT a count of zero peers below the floor" >&2
    exit 3
fi
