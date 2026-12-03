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
# Usage:
#   release-sigset-gate.sh decide <this_version> <prev_version>
#       prints `verify` or `skip`; exits 1 if the gate would have to skip when
#       it is not allowed to.
#   release-sigset-gate.sh run <this_version> <prev_version> <draft_dir> <prev_freenet_binary>
set -euo pipefail

# The first release built with the hybrid verifier. Must equal the version the
# release carrying #6564 ships as; confirm at that cut.
PQ_SIGNING_FIRST_VERSION="${PQ_SIGNING_FIRST_VERSION:-0.2.172}"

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

run() {
  local this="$1" prev="$2" dir="$3" bin="$4" decision
  decision="$(decide "$this" "$prev")"
  if [ "$decision" = skip ]; then
    echo "SKIP: v$prev predates the hybrid verifier ($PQ_SIGNING_FIRST_VERSION); allowed for v$this only."
    return 0
  fi
  if [ ! -x "$bin" ]; then
    echo "::error::release-sigset-gate: previous release binary $bin is missing or not executable" >&2
    return 1
  fi
  echo "Verifying the draft with v$prev's own verifier ($("$bin" --version | head -n1))"
  if ! "$bin" verify-release "$dir" --expect release; then
    echo "::error::v$prev's verifier REJECTS this release's signature set. Nodes on v$prev could not install it; do not publish." >&2
    return 1
  fi
}

case "${1:-}" in
  decide) shift; [ "$#" -eq 2 ] || { echo "usage: $0 decide <this> <prev>" >&2; exit 2; }; decide "$@" ;;
  run)    shift; [ "$#" -eq 4 ] || { echo "usage: $0 run <this> <prev> <dir> <bin>" >&2; exit 2; }; run "$@" ;;
  *) echo "usage: $0 decide|run ..." >&2; exit 2 ;;
esac
