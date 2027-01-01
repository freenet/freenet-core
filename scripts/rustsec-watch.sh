#!/usr/bin/env bash
# RustSec advisory watch. What to do about a finding: docs/security-advisories.md.
#
# Usage: scripts/rustsec-watch.sh scheduled
#        scripts/rustsec-watch.sh list [<git-ref>]   (e.g. a release tag)
#        scripts/rustsec-watch.sh pr <base-ref>      (e.g. origin/main)
#
# Two lockfiles are audited (a finding is keyed on advisory id + crate + version):
#   1. Cargo.lock as is.
#   2. A synthetic lockfile naming the upstream crates behind each freenet-quinn*
#      fork crate PRESENT in the lock (scripts/rustsec-fork-upstream.map),
#      because the fork's renamed crates are invisible to RustSec. No fork in
#      the lock means no synthetic lock and no map needed.
#
# scheduled: fail (exit 1) on a vulnerability or unsound advisory against any
#            crate that is not in scripts/rustsec-baseline.tsv, or whose
#            baseline entry has expired.
# list:      the same question about Cargo.lock at <git-ref> (default: the
#            working tree), for programs. Prints only the unaccepted findings
#            on stdout, as TSV (id, crate, version, kind, lockfile, title), and
#            everything else on stderr. Exit 1 if there are any. The baseline is
#            always the working tree's: triage is current, the release is old.
# pr:        fail (exit 1) only for findings (any crate) absent from <base-ref>.
#
# Every run first audits scripts/rustsec-watch-fixture.lock and fails unless the
# known advisory is reported, so a cargo-audit output change or an empty
# advisory database cannot turn the watch into a silent green.
#
# Env: RUSTSEC_FORK_MAP overrides the map file; RUSTSEC_TODAY overrides the
# date (tests); RUSTSEC_AUDIT_ARGS adds cargo-audit flags (tests). Exit: 0 ok, 1 findings, 2 usage, 3 tooling/config failure.
# Exit 1 means findings, so a command that fails unexpectedly must not exit 1.
set -eEuo pipefail
trap 'echo "::error::rustsec-watch.sh failed at line $LINENO" >&2; exit 3' ERR

mode="${1:-}"
base_ref="${2:-}"
root="$(git rev-parse --show-toplevel)"
map="${RUSTSEC_FORK_MAP:-$root/scripts/rustsec-fork-upstream.map}"
baseline="$root/scripts/rustsec-baseline.tsv"
today="${RUSTSEC_TODAY:-$(date -u +%F)}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# To stderr: some callers run with stdout redirected into a work file.
die() { echo "::error::$*" >&2; exit 3; }

# fork_lock <lockfile> <mapfile> <out>: writes a lockfile with the upstream
# crate for each freenet-quinn* package in <lockfile>. Returns 1 if there are none.
fork_lock() {
  local lock="$1" mapf="$2" out="$3" f forks n=0
  # No match is an answer; any other grep failure is not.
  forks="$({ grep -oE '^name = "freenet-quinn[a-z-]*"' "$lock" || [ $? -eq 1 ]; } | cut -d'"' -f2 | sort -u)" \
    || die "cannot read the crate names in $lock"
  [ -n "$forks" ] || return 1
  { echo 'version = 3'; echo
    while read -r f; do
      [ -f "$mapf" ] || die "$f is in the lockfile but $mapf does not exist; its upstream advisories are not being watched"
      local row; row="$(awk -v f="$f" '$1==f {print $2, $3}' "$mapf")"
      [ -n "$row" ] || die "$f is in the lockfile but not in $mapf; its upstream advisories are not being watched"
      read -r up ver <<<"$row"
      printf '[[package]]\nname = "%s"\nversion = "%s"\nsource = "registry+https://github.com/rust-lang/crates.io-index"\n\n' "$up" "$ver"
      n=$((n + 1))
    done <<<"$forks"
  } >"$out"
  [ "$n" -gt 0 ]
}

# audit <lockfile> <out.json>: cargo-audit exits 1 for vulnerabilities; any
# other failure (no DB, parse error) fails the job.
audit() {
  local rc=0
  grep -q '^\[\[package\]\]' "$1" || die "no packages in $1"
  # RUSTSEC_AUDIT_ARGS: extra cargo-audit flags (the self-test passes
  # --no-fetch after fetching the advisory database once). Unquoted on purpose.
  # shellcheck disable=SC2086
  cargo audit ${RUSTSEC_AUDIT_ARGS:-} --file "$1" --json >"$2" 2>"$2.err" || rc=$?
  if [ "$rc" -gt 1 ] || ! jq -e '.vulnerabilities.list' "$2" >/dev/null 2>&1; then
    cat "$2.err" >&2; die "cargo audit failed to run on $1 (exit $rc)"
  fi
  # A stray audit.toml (in .cargo/, which git ignores, or in $CARGO_HOME) can
  # hide findings without a trace. Accept only the default settings.
  jq -e '.settings | (.ignore == []) and (.target_arch == []) and (.target_os == []) and (.severity == null)
         and (.informational_warnings | index("unsound") != null)' "$2" >/dev/null \
    || die "cargo audit ran with settings that can hide findings (look for an audit.toml): $(jq -c .settings "$2")"
}

# findings <json> <label>: TSV rows id, crate, version, kind, label, title.
findings() {
  jq -r --arg l "$2" '
    (.vulnerabilities.list[]? | [.advisory.id, .package.name, .package.version, "vulnerability", $l, .advisory.title]),
    (.warnings.unsound[]?     | [.advisory.id, .package.name, .package.version, "unsound", $l, .advisory.title])
    | @tsv' "$1"
}

# collect <lockfile> <mapfile> <label-prefix> <out.tsv>: all findings for one
# tree (its lock plus the upstream crates of its forks).
collect() {
  local lock="$1" mapf="$2" out="$4"
  audit "$lock" "$work/c.json"
  findings "$work/c.json" "Cargo.lock" >"$out"
  if fork_lock "$lock" "$mapf" "$work/c-fork.lock"; then
    audit "$work/c-fork.lock" "$work/c-fork.json"
    findings "$work/c-fork.json" "fork-upstream" >>"$out"
  fi
}

# One row per (id, crate, version): the same finding from both lockfiles is one.
dedupe() { sort -t$'\t' -k1,3 -u "$1" >"$1.u" && mv "$1.u" "$1"; }

# baseline_state <id> <crate> <version>: new, malformed, expired or accepted.
baseline_state() {
  awk -F'\t' -v i="$1" -v n="$2" -v v="$3" -v today="$today" '
    $1==i && $2==n && $3==v { found=1; why=$4; until=$5; exit }
    END {
      if (!found) print "new"
      else if (why ~ /^[ ]*$/ || until !~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]$/) print "malformed"
      else if (today > until) print "expired"
      else print "accepted"
    }' "$work/baseline.tsv"
}

# An empty ref is refused: `list "$tag"` with an empty tag must not report the
# working tree as if it were the release.
usage() { echo "usage: $0 scheduled | list [<git-ref>] | pr <base-ref>" >&2; exit 2; }
case "$mode:$#" in
  scheduled:1 | list:1) ;;
  list:2 | pr:2) [ -n "$base_ref" ] || usage ;;
  *) usage ;;
esac

# list answers a program: only findings go to stdout, all messages to stderr.
exec 3>&1
[ "$mode" = list ] && exec 1>&2

# Self-test: the watch must be able to see a known advisory.
audit "$root/scripts/rustsec-watch-fixture.lock" "$work/fixture.json"
fixture_ids=$(findings "$work/fixture.json" fixture | cut -f1 || true) # captured, not piped into grep -q (SIGPIPE under pipefail)
grep -qx RUSTSEC-2023-0063 <<<"$fixture_ids" \
  || die "self-test failed: scripts/rustsec-watch-fixture.lock should report RUSTSEC-2023-0063 and did not (cargo-audit or jq failed, its output changed, or the advisory database is empty)"

# at_ref <ref> <name>: Cargo.lock and the fork map at <ref>, as $work/<name>.*.
at_ref() {
  git -C "$root" show "$1:Cargo.lock" >"$work/$2.lock" || die "cannot read Cargo.lock at $1"
  git -C "$root" show "$1:scripts/rustsec-fork-upstream.map" >"$work/$2.map" 2>/dev/null \
    || { rm -f "$work/$2.map"; [ ! -f "$map" ] || cp "$map" "$work/$2.map"; } # no map at that ref yet; fork_lock refuses if one is needed
}

grep -vE '^(#|$)' "$baseline" >"$work/baseline.tsv" || true

if [ "$mode" = list ] && [ -n "$base_ref" ]; then
  at_ref "$base_ref" listed
  collect "$work/listed.lock" "$work/listed.map" x "$work/all.tsv"
else
  collect "$root/Cargo.lock" "$map" x "$work/all.tsv"
fi
dedupe "$work/all.tsv"
echo "findings (vulnerability or unsound): $(wc -l <"$work/all.tsv")"

if [ "$mode" = list ]; then
  status=0
  while IFS=$'\t' read -r id name ver kind label title; do
    state="$(baseline_state "$id" "$name" "$ver")"
    [ -n "$state" ] || die "could not look up $id $name $ver in the baseline"
    [ "$state" = accepted ] && continue
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$id" "$name" "$ver" "$kind" "$label" "$title" >&3; status=1
  done <"$work/all.tsv"
  exit "$status"
fi

if [ "$mode" = pr ]; then
  at_ref "$base_ref" base
  collect "$work/base.lock" "$work/base.map" x "$work/base.tsv"
  cut -f1-3 "$work/base.tsv" | sort -u >"$work/base.keys"
  new=0
  while IFS=$'\t' read -r id name ver kind label title; do
    printf '%s\t%s\t%s\n' "$id" "$name" "$ver" | grep -qxFf "$work/base.keys" && continue
    echo "::error::new finding introduced by this PR: $id $name $ver ($kind, $label): $title"; new=1
  done <"$work/all.tsv"
  [ "$new" -eq 0 ] && echo "no new findings relative to $base_ref"
  exit "$new"
fi

# scheduled: every crate gates. A crate nobody thought to list must not turn an
# advisory into a green run.
status=0
echo "== $(wc -l <"$work/all.tsv") finding(s), $(wc -l <"$work/baseline.tsv") baseline entr(ies)"
while IFS=$'\t' read -r id name ver kind label title; do
  case "$(baseline_state "$id" "$name" "$ver")" in
    new) echo "::error::NEW advisory $id $name $ver ($kind, $label): $title"; status=1 ;;
    malformed) echo "::error::baseline entry for $id $name $ver needs a reason and a YYYY-MM-DD expiry"; status=1 ;;
    expired) echo "::error::baseline entry for $id $name $ver EXPIRED"; status=1 ;;
    accepted) echo "accepted: $id $name $ver" ;;
    *) die "baseline_state gave no answer for $id $name $ver" ;;
  esac
done <"$work/all.tsv"
# Baseline entries that no longer match anything.
cut -f1-3 "$work/all.tsv" >"$work/all.keys"
while IFS=$'\t' read -r id name ver _; do
  printf '%s\t%s\t%s\n' "$id" "$name" "$ver" | grep -qxFf "$work/all.keys" \
    || echo "::warning::baseline entry $id $name $ver matches nothing here any more: delete it from scripts/rustsec-baseline.tsv once the latest release does not have that version either"
done <"$work/baseline.tsv"
exit "$status"
