#!/usr/bin/env bash
# Previous-release gate for the hybrid release signature (#6564).
#
# Runs the PREVIOUS release's own `freenet verify-release` against this draft's
# SHA256SUMS.txt + SHA256SUMS.txt.sigset. The fleet updates FROM the previous
# release, so its verifier, not this tree's, decides whether nodes can install
# this one. In particular this is what catches a change in how freenet-crypto
# (or any other verifier dependency) encodes or checks signatures: the new binary would verify its own output, and every deployed
# node would refuse it.
#
# Releases before PQ_SIGNING_FIRST_VERSION have no `verify-release` and ignore
# the .sigset, so there is nothing to run for them. That skip is allowed only
# while it can be legitimate: for the first hybrid-signed release and the one
# after it. Past that the previous release must itself carry the verifier, so a
# skip there means the gate has stopped working, and it FAILS.
#
# Once the previous release is newer than PQ_SIGNING_FIRST_VERSION, the OLDEST
# hybrid release's binary verifies the draft too: nodes still on it update
# straight to this release, and its verifier is the one furthest from this
# tree's.
#
# Usage:
#   release-sigset-gate.sh predecessor <this_version>   < tag names, one per line
#       prints the highest X.Y.Z below <this_version> (the release nodes update
#       FROM). Works for a recovery re-run of an older tag too.
#   release-sigset-gate.sh decide <this_version> <prev_version>
#       prints `verify` or `skip`; exits 1 if the gate would have to skip when
#       it is not allowed to.
#   release-sigset-gate.sh needs-first <prev_version>
#       prints `yes` when the oldest hybrid release must verify too, else `no`.
#   release-sigset-gate.sh first
#       prints PQ_SIGNING_FIRST_VERSION.
#   release-sigset-gate.sh run <this> <prev> <draft_dir> <release|recovery> <prev_bin> [<first_bin>]
set -euo pipefail

# The first release built with the hybrid verifier. Must equal the version the
# release carrying #6564 ships as; confirm at that cut. The environment can
# override it only together with RELEASE_SIGSET_GATE_TEST=1, so a stray
# variable on a runner cannot move the gate.
PQ_SIGNING_FIRST_VERSION_DEFAULT=0.2.172
if [ "${RELEASE_SIGSET_GATE_TEST:-}" = 1 ] && [ -n "${PQ_SIGNING_FIRST_VERSION:-}" ]; then
  :
else
  PQ_SIGNING_FIRST_VERSION="$PQ_SIGNING_FIRST_VERSION_DEFAULT"
fi

is_semver() { [[ "$1" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; }
# version_lt A B: true when A < B.
version_lt() { [ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -n1)" = "$1" ]; }
next_patch() { local a b c; IFS=. read -r a b c <<<"$1"; echo "$a.$b.$((c + 1))"; }

decide() {
  local this="$1" prev="$2"
  if ! is_semver "$this" || ! is_semver "$prev" || ! is_semver "$PQ_SIGNING_FIRST_VERSION"; then
    echo "::error::release-sigset-gate: versions must be X.Y.Z (this=$this prev=$prev first=$PQ_SIGNING_FIRST_VERSION)" >&2
    return 1
  fi
  if ! version_lt "$prev" "$this"; then
    echo "::error::release-sigset-gate: previous release $prev is not older than $this" >&2
    return 1
  fi
  if ! version_lt "$prev" "$PQ_SIGNING_FIRST_VERSION"; then
    echo verify
    return 0
  fi
  local last_skip
  last_skip="$(next_patch "$PQ_SIGNING_FIRST_VERSION")"
  if version_lt "$last_skip" "$this"; then
    echo "::error::release-sigset-gate: the previous release ($prev) predates the hybrid verifier ($PQ_SIGNING_FIRST_VERSION), and this release ($this) is past $last_skip, the last one allowed to skip. Either the previous-release lookup is wrong or PQ_SIGNING_FIRST_VERSION is; the gate would otherwise stop checking anything." >&2
    return 1
  fi
  echo skip
}

predecessor() {
  local this="$1" tag v best=""
  is_semver "$this" || { echo "::error::release-sigset-gate: bad version $this" >&2; return 1; }
  while IFS= read -r tag; do
    v="${tag#v}"
    is_semver "$v" || continue
    version_lt "$v" "$this" || continue
    if [ -z "$best" ] || version_lt "$best" "$v"; then best="$v"; fi
  done
  if [ -z "$best" ]; then
    echo "::error::release-sigset-gate: no published release below $this" >&2
    return 1
  fi
  echo "$best"
}

needs_first() {
  if version_lt "$PQ_SIGNING_FIRST_VERSION" "$1"; then echo yes; else echo no; fi
}

verify_with() { # <label version> <bin> <dir> <expect>
  local v="$1" bin="$2" dir="$3" expect="$4"
  if [ ! -x "$bin" ]; then
    echo "::error::release-sigset-gate: the v$v binary ($bin) is missing or not executable" >&2
    return 1
  fi
  echo "Verifying the draft with v$v's own verifier ($("$bin" --version | head -n1)), expecting the $expect key set"
  if ! "$bin" verify-release "$dir" --expect "$expect"; then
    echo "::error::v$v's verifier REJECTS this release's signature set. Nodes on v$v could not install it; do not publish." >&2
    return 1
  fi
}

run() {
  local this="$1" prev="$2" dir="$3" expect="$4" bin="$5" first_bin="${6:-}" decision
  case "$expect" in
    release|recovery) ;;
    *) echo "::error::release-sigset-gate: expected key set must be release or recovery, got '$expect'" >&2; return 1 ;;
  esac
  decision="$(decide "$this" "$prev")"
  if [ "$decision" = skip ]; then
    echo "SKIP: v$prev predates the hybrid verifier ($PQ_SIGNING_FIRST_VERSION); allowed for v$this only."
    return 0
  fi
  verify_with "$prev" "$bin" "$dir" "$expect"
  if [ "$(needs_first "$prev")" = yes ]; then
    verify_with "$PQ_SIGNING_FIRST_VERSION" "$first_bin" "$dir" "$expect"
  fi
}

case "${1:-}" in
  predecessor) shift; [ "$#" -eq 1 ] || { echo "usage: $0 predecessor <this>" >&2; exit 2; }; predecessor "$@" ;;
  decide) shift; [ "$#" -eq 2 ] || { echo "usage: $0 decide <this> <prev>" >&2; exit 2; }; decide "$@" ;;
  needs-first) shift; [ "$#" -eq 1 ] || { echo "usage: $0 needs-first <prev>" >&2; exit 2; }; needs_first "$@" ;;
  first) echo "$PQ_SIGNING_FIRST_VERSION" ;;
  run) shift; { [ "$#" -eq 5 ] || [ "$#" -eq 6 ]; } || { echo "usage: $0 run <this> <prev> <dir> <release|recovery> <prev_bin> [<first_bin>]" >&2; exit 2; }; run "$@" ;;
  *) echo "usage: $0 predecessor|decide|needs-first|first|run ..." >&2; exit 2 ;;
esac
