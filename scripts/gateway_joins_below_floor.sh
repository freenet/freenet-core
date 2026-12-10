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
#                       An archived record without a top-level `resource` (written
#                       before 2026-12-10) has no reporter version, so its
#                       older/newer stay unresolved.
#   --since-hours N     only events newer than N hours (default: all input)
#   --reporter ADDR     only count events whose reporter address is exactly ADDR
#                       (the text after the `@` in the peer_id, up to the space),
#                       e.g. `--reporter 5.9.111.215:31337`; repeat for several. The
#                       peer_id is self-declared by whoever uploads the event, so this
#                       filter is NOT authentication: it only narrows the input to
#                       the addresses you name, and a forged record claiming one of
#                       them passes (the duplicate-hour warning is the only hint).
#   --max-cell N        reject a cell above N handshakes (default 100000 per
#                       version, transport and hour, far above any real gateway)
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

usage() { echo "usage: $0 [--since-hours N] [--reporter ADDR] [--max-cell N] <floor X.Y.Z> [collector-log ...]" >&2; exit 2; }
since_hours=""
max_cell=100000
reporters=()
positional=()
while (($# > 0)); do
    case "$1" in
        --since-hours) (($# >= 2)) || usage; since_hours="$2"; shift 2 ;;
        --reporter) (($# >= 2)) || usage; reporters+=("${2#@}"); shift 2 ;;
        --max-cell) (($# >= 2)) || usage; max_cell="$2"; shift 2 ;;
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
if ! [[ "$max_cell" =~ ^[0-9]+$ ]]; then
    echo "--max-cell must be a whole number, got '$max_cell'" >&2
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
read_inputs() {
    if ((${#files[@]} == 0)); then cat; return; fi
    local f
    for f in "${files[@]}"; do
        case "$f" in
            *.gz) gzip -dc -- "$f" || return 1 ;;
            *) cat -- "$f" || return 1 ;;
        esac
    done
}

out=$(read_inputs \
    | filter '"join_versions"' | filter 'gateway_joins' \
    | jq -Rrn --argjson cutoff "$cutoff_ns" --arg floor "$floor" --argjson reporters "$reporters_json" --argjson maxcell "$max_cell" '
  def ver: split(".") | map(tonumber);
  def isver: test("^[0-9]+\\.[0-9]+\\.[0-9]+$");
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
         | . + {resource: $res}),
       select((has("resourceLogs") | not) and has("body")));
  def own_of: [(.resource | objects | .attributes | arrays | .[] | objects
                | select(.key == "service.version") | .value | objects | .stringValue | strings)][0] // "?";
  def pct(n; d): if d == 0 then "n/a" else "\(n * 1000 / d | round / 10)%" end;
  ($floor | ver) as $F
  | [inputs | (try fromjson catch null)] as $lines
  | ($lines | map(select(. == null)) | length) as $bad_lines
  | [ $lines[] | select(. != null) | recs
      | select(attr("event_type") == "join_versions")
      | {t: (try (.timeUnixNano | tonumber) catch null),
         peer: (attr("peer_id") // "?"),
         addr: addr,
         own: own_of,
         body: ([.body | objects | .stringValue | strings | try fromjson catch null | objects][0])}
      | select(.body != null and ((.body.gateway_joins? // null) | type) == "object") ] as $recs
  | ($recs | map(select(.t == null)) | length) as $no_ts
  | ($recs | map(select(.t != null and .t >= $cutoff
        and (($reporters | length) == 0 or (.addr as $a | any($reporters[]; . == $a)))))) as $kept
  | ($kept | group_by([.addr, (.t / 3600000000000 | floor)]) | map(select(length > 1)) | length) as $dup_hours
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
  [ $kept[] | .own as $ov | .body.gateway_joins | to_entries[]
    | (if (.value | type) == "object" then .value | to_entries[]
       else {key: "?", value: null} end)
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
  "SUMMARY\tfloor=\($floor)\tcells=\($cs | length)\trecords=\($kept | length)\tskipped_lines=\($bad_lines)\tskipped_records_without_timestamp=\($no_ts)\tskipped_invalid_cells=\($bad_cells)\tduplicate_reporter_hours=\($dup_hours)",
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
dups=$(grep -o 'duplicate_reporter_hours=[0-9]*' <<<"$out" | cut -d= -f2 || true)
if [[ -n "$dups" && "$dups" != 0 ]]; then
    echo "warning: $dups reporter-hours have more than one gateway_joins record; a gateway reports once an hour, so check for a forged or duplicated upload (peer_id is self-declared)" >&2
fi
if [[ "$out" == NO_DATA* ]]; then
    echo "no gateway_joins data in the window: this is NOT a count of zero peers below the floor" >&2
    exit 3
fi
