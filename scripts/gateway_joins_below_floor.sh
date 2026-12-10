#!/usr/bin/env bash
# Count gateway handshakes by joiner version from the `join_versions` telemetry
# event (#5940), and split them around a proposed minimum compatible version.
# Used by docs/RELEASING.md, "Before raising it".
#
# Usage: gateway_joins_below_floor.sh [--since-hours N] <floor> [collector-log ...]
#
#   <floor>        proposed min-compatible-version, X.Y.Z
#   collector-log  OTLP JSON Lines files written by the telemetry collector
#                  (default: stdin). Read them with sudo on nova, for example
#                  `sudo cat /mnt/media/freenet-telemetry/logs-*.jsonl`.
#   --since-hours  only events newer than this (default 72, about the
#                  collector's raw retention)
#
# Output is tab-separated: a table of version, handshakes, small cells ("<5"),
# and the largest count the cells could hide; then SUMMARY lines. A small cell
# is 1 to 4 handshakes, so min counts it as 1 and max as 4. The counts are
# successful inbound gateway handshakes, not distinct nodes. Env GATEWAY_JOINS_NOW_NS
# overrides the clock (tests).
set -euo pipefail

since_hours=72
if [[ "${1:-}" == "--since-hours" ]]; then
    since_hours="${2:?--since-hours needs a number}"
    shift 2
fi
floor="${1:?usage: $0 [--since-hours N] <floor X.Y.Z> [collector-log ...]}"
shift
if ! [[ "$floor" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "floor must be X.Y.Z, got '$floor'" >&2
    exit 2
fi
if ! [[ "$since_hours" =~ ^[0-9]+$ ]]; then
    echo "--since-hours must be a whole number, got '$since_hours'" >&2
    exit 2
fi
now_ns="${GATEWAY_JOINS_NOW_NS:-$(date +%s)000000000}"
cutoff_ns=$((now_ns - since_hours * 3600 * 1000000000))

# grep first: the log is far too large to parse with jq in full. `|| true`
# because no match is an answer (zero records), reported below.
{ if (($# > 0)); then cat -- "$@"; else cat; fi; } \
    | { grep -a '"join_versions"' || true; } \
    | { grep -a 'gateway_joins' || true; } \
    | jq -rn --argjson cutoff "$cutoff_ns" --arg floor "$floor" --argjson since "$since_hours" '
  def ver: split(".") | map(tonumber);
  def cells:
    .resourceLogs[]?.scopeLogs[]?.logRecords[]?
    | select(any(.attributes[]?; .key == "event_type" and .value.stringValue == "join_versions"))
    | select((.timeUnixNano | tonumber) >= $cutoff)
    | (.body.stringValue | try fromjson catch null) as $b
    | select($b != null and ($b.gateway_joins | type) == "object")
    | $b.gateway_joins | to_entries[] | .value | to_entries[]
    | {label: .key,
       n: (if (.value | type) == "number" then .value else 0 end),
       small: (if .value == "<5" then 1 else 0 end)};
  [inputs | cells] as $c
  | ($c | group_by(.label) | map({label: .[0].label,
        n: (map(.n) | add), small: (map(.small) | add)})) as $rows
  | def class:
      if .label == "older" or .label == "newer" or .label == "unknown" then .label
      elif (.label | ver) < ($floor | ver) then "below"
      else "at_or_above" end;
  ($rows | map(. + {class: class, max: (.n + 4 * .small)})) as $r
  | def sum(c; f): [$r[] | select(.class == c) | f] | add // 0;
  def lo(c): sum(c; .n + .small);
  "version\thandshakes\tsmall_cells\tmax_handshakes\tclass",
  ($r | sort_by(if (.label | test("^[0-9]")) then (.label | ver) else [999999, .label] end)[]
      | [.label, .n, .small, .max, .class] | @tsv),
  "SUMMARY\tfloor=\($floor)\twindow_hours=\($since)\tgateway_join_cells=\($c | length)",
  "SUMMARY\tbelow_floor_handshakes\tmin=\(lo("below"))\tmax=\(sum("below"; .max))",
  "SUMMARY\tat_or_above_handshakes\tmin=\(lo("at_or_above"))\tmax=\(sum("at_or_above"; .max))",
  "SUMMARY\tolder_handshakes_unresolved\tmin=\(lo("older"))\tmax=\(sum("older"; .max))",
  "SUMMARY\tunknown_handshakes\tmin=\(lo("unknown"))\tmax=\(sum("unknown"; .max))",
  "SUMMARY\tnewer_handshakes\tmin=\(lo("newer"))\tmax=\(sum("newer"; .max))"
'
