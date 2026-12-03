#!/usr/bin/env bash
# Tests scripts/release-sigset-gate.sh (#6564), in particular that it FAILS
# rather than skipping once the release is past PQ_SIGNING_FIRST_VERSION + 1.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
G="$HERE/release-sigset-gate.sh"
pass=0; failn=0
ok()  { echo "ok - $1"; pass=$((pass + 1)); }
bad() { echo "not ok - $1"; failn=$((failn + 1)); }
dec() { # want_rc want_out this prev [first]
  local out rc=0
  out="$(PQ_SIGNING_FIRST_VERSION="${5:-0.2.172}" bash "$G" decide "$3" "$4" 2>/dev/null)" || rc=$?
  if [ "$rc" -eq "$1" ] && [ "$out" = "$2" ]; then ok "decide $3 from $4 -> ${2:-fail}"; else bad "decide $3 from $4: rc=$rc out=$out"; fi
}
dec 0 skip   0.2.172 0.2.171   # first hybrid release, previous has no verifier
dec 0 skip   0.2.173 0.2.171   # N+1 after a pulled N: still allowed
dec 1 ""     0.2.174 0.2.171   # past N+1 and would skip: FAIL
dec 1 ""     0.3.0   0.2.171   # minor bump past N+1: FAIL
dec 0 verify 0.2.173 0.2.172   # previous carries the verifier
dec 0 verify 0.2.180 0.2.179
dec 1 ""     0.2.172 0.2.172   # previous is not older
dec 1 ""     0.2.171 0.2.172
dec 1 ""     v0.2.173 0.2.172  # malformed
dec 0 verify 0.2.10  0.2.9 0.2.9  # numeric, not lexical, comparison

tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
printf '#!/bin/sh\n[ "$1" = --version ] && { echo "freenet 0.2.172"; exit 0; }\necho "args:$*" >> %s/calls; exit 0\n' "$tmp" > "$tmp/good"
printf '#!/bin/sh\n[ "$1" = --version ] && { echo "freenet 0.2.172"; exit 0; }\nexit 1\n' > "$tmp/bad"
chmod +x "$tmp/good" "$tmp/bad"
if bash "$G" run 0.2.173 0.2.172 "$tmp/draft" "$tmp/good" >/dev/null 2>&1 \
   && grep -qx "args:verify-release $tmp/draft --expect release" "$tmp/calls"; then
  ok "run invokes the previous binary's verify-release on the draft"
else bad "run did not invoke verify-release as expected"; fi
if bash "$G" run 0.2.173 0.2.172 "$tmp/draft" "$tmp/bad" >/dev/null 2>&1; then
  bad "run passed when the previous verifier rejected"; else ok "run fails when the previous verifier rejects"; fi
if bash "$G" run 0.2.173 0.2.172 "$tmp/draft" "$tmp/missing" >/dev/null 2>&1; then
  bad "run passed with no previous binary"; else ok "run fails with no previous binary"; fi
if bash "$G" run 0.2.174 0.2.171 "$tmp/draft" "$tmp/good" >/dev/null 2>&1; then
  bad "run skipped past N+1"; else ok "run fails instead of skipping past N+1"; fi

# The default N in the script must match the one release_keys.rs documents.
first="$(grep -oE '^PQ_SIGNING_FIRST_VERSION="\$\{PQ_SIGNING_FIRST_VERSION:-[0-9.]+\}"' "$G" | grep -oE '[0-9]+\.[0-9]+\.[0-9]+')"
if [ -n "$first" ] && grep -qF "PQ_SIGNING_FIRST_VERSION: &str = \"$first\"" "$HERE/../crates/core/src/bin/commands/update/release_keys.rs"; then
  ok "PQ_SIGNING_FIRST_VERSION ($first) matches release_keys.rs"
else bad "PQ_SIGNING_FIRST_VERSION in the script ($first) does not match release_keys.rs"; fi

# Wiring in attach-to-release: upload the draft, then verify what GitHub serves
# for it (this release's binary, then the previous release's), all before the
# irreversible crates.io publish and the un-draft. Comment lines are skipped so
# prose that names a command cannot stand in for it.
W="$HERE/../.github/workflows/cross-compile.yml"
code_line() { grep -nE "$1" "$W" | grep -vE '^[0-9]+:[[:space:]]*#' | head -n1 | cut -d: -f1; }
up="$(code_line 'gh release upload "\$TAG_NAME"')"
dl="$(code_line "gh release download .*--pattern 'SHA256SUMS\.txt\*'")"
own="$(code_line 'verify-release "\$DRAFT_DIR" --expect release')"
gate="$(code_line 'scripts/release-sigset-gate\.sh run')"
crates="$(code_line 'name: Publish crates to crates\.io')"
pub="$(code_line '\-\-draft=false')"
if [ -n "$up" ] && [ -n "$dl" ] && [ -n "$own" ] && [ -n "$gate" ] && [ -n "$crates" ] && [ -n "$pub" ] \
   && [ "$up" -lt "$dl" ] && [ "$dl" -lt "$own" ] && [ "$own" -lt "$gate" ] \
   && [ "$gate" -lt "$crates" ] && [ "$crates" -lt "$pub" ]; then
  ok "draft download, both verifiers, then crates.io, then the un-draft"
else bad "gate wiring: upload=$up download=$dl own=$own prev=$gate crates=$crates undraft=$pub"; fi
# The upload must refuse a release without the signature set.
if grep -qE '^[[:space:]]*ASSETS="\$ASSETS SHA256SUMS\.txt\.sigset"' "$W"; then
  ok "the uploaded ASSETS include SHA256SUMS.txt.sigset"
else bad "ASSETS does not include SHA256SUMS.txt.sigset"; fi

echo "$pass passed, $failn failed"
[ "$failn" -eq 0 ]
