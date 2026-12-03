#!/usr/bin/env bash
# Tests scripts/release-sigset-gate.sh (#6564) and its wiring in the release
# workflows. In particular: it FAILS rather than skipping once the release is
# past PQ_SIGNING_FIRST_VERSION + 1, it picks the real predecessor for an older
# tag, it also runs the oldest hybrid release's verifier, and every verify step
# the release relies on is still wired with the right key-set role.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
G="$HERE/release-sigset-gate.sh"
W="$HERE/../.github/workflows/cross-compile.yml"
RW="$HERE/../.github/workflows/release.yml"
pass=0; failn=0
ok()  { echo "ok - $1"; pass=$((pass + 1)); }
bad() { echo "not ok - $1"; failn=$((failn + 1)); }
gate() { RELEASE_SIGSET_GATE_TEST=1 PQ_SIGNING_FIRST_VERSION="${FIRST:-0.2.172}" bash "$G" "$@"; }

# ---- decide ----
dec() { # want_rc want_out this prev [first]
  local out rc=0
  out="$(FIRST="${5:-0.2.172}" gate decide "$3" "$4" 2>/dev/null)" || rc=$?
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

# ---- the env override needs the test switch ----
out="$(PQ_SIGNING_FIRST_VERSION=0.2.100 bash "$G" first)"
[ "$out" = "$(grep -E '^PQ_SIGNING_FIRST_VERSION_DEFAULT=' "$G" | cut -d= -f2)" ] \
  && ok "PQ_SIGNING_FIRST_VERSION from the environment is ignored without RELEASE_SIGSET_GATE_TEST" \
  || bad "a stray PQ_SIGNING_FIRST_VERSION moved the gate ($out)"
out="$(FIRST=0.2.100 gate first)"
[ "$out" = 0.2.100 ] && ok "the override works under RELEASE_SIGSET_GATE_TEST=1" || bad "override under test: $out"

# ---- predecessor ----
pred() { # want this tags...
  local want="$1" this="$2" out rc=0; shift 2
  out="$(printf '%s\n' "$@" | gate predecessor "$this" 2>/dev/null)" || rc=$?
  if [ "$out" = "$want" ]; then ok "predecessor of $this is ${want:-none}"; else bad "predecessor of $this: got '$out' rc=$rc want '$want'"; fi
}
pred 0.2.172 0.2.173 v0.2.173 v0.2.172 v0.2.171
pred 0.2.172 0.2.173 v0.2.175 v0.2.174 v0.2.172 v0.2.171   # recovery re-run of an older tag
pred 0.2.9   0.2.10  v0.2.9 v0.2.10 v0.2.8                  # numeric order
pred 0.2.171 0.2.172 v0.2.171 nightly v0.2.172-rc1 v0.2.170
pred ""      0.2.1   v0.2.5

# ---- needs-first ----
[ "$(FIRST=0.2.172 gate needs-first 0.2.172)" = no ] && ok "previous == first: no extra check" || bad "needs-first 0.2.172"
[ "$(FIRST=0.2.172 gate needs-first 0.2.173)" = yes ] && ok "previous newer than first: oldest hybrid release verifies too" || bad "needs-first 0.2.173"

# ---- run ----
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
mkbin() { # name rc
  printf '#!/bin/sh\n[ "$1" = --version ] && { echo "freenet x"; exit 0; }\necho "%s:$*" >> %s/calls; exit %s\n' "$1" "$tmp" "$2" > "$tmp/$1"
  chmod +x "$tmp/$1"
}
mkbin good 0; mkbin bad 1; mkbin first 0; mkbin firstbad 1
runs() { : > "$tmp/calls"; FIRST=0.2.172 gate run "$@" >/dev/null 2>&1; }
if runs 0.2.173 0.2.172 "$tmp/d" release "$tmp/good" && grep -qx "good:verify-release $tmp/d --expect release" "$tmp/calls"; then
  ok "run invokes the previous binary's verify-release on the draft"; else bad "run did not invoke verify-release as expected"; fi
if runs 0.2.173 0.2.172 "$tmp/d" recovery "$tmp/good" && grep -qx "good:verify-release $tmp/d --expect recovery" "$tmp/calls"; then
  ok "run passes the recovery role through"; else bad "recovery role not passed"; fi
runs 0.2.173 0.2.172 "$tmp/d" bogus "$tmp/good" && bad "run accepted a bogus role" || ok "run rejects a bogus role"
runs 0.2.173 0.2.172 "$tmp/d" release "$tmp/bad" && bad "run passed when the previous verifier rejected" || ok "run fails when the previous verifier rejects"
runs 0.2.173 0.2.172 "$tmp/d" release "$tmp/missing" && bad "run passed with no previous binary" || ok "run fails with no previous binary"
runs 0.2.174 0.2.171 "$tmp/d" release "$tmp/good" && bad "run skipped past N+1" || ok "run fails instead of skipping past N+1"
if runs 0.2.175 0.2.174 "$tmp/d" release "$tmp/good" "$tmp/first" && grep -qx "first:verify-release $tmp/d --expect release" "$tmp/calls"; then
  ok "run also verifies with the oldest hybrid release"; else bad "oldest hybrid release not checked"; fi
runs 0.2.175 0.2.174 "$tmp/d" release "$tmp/good" && bad "run passed without the oldest hybrid binary" || ok "run fails without the oldest hybrid binary"
runs 0.2.175 0.2.174 "$tmp/d" release "$tmp/good" "$tmp/firstbad" && bad "run passed when the oldest hybrid verifier rejected" || ok "run fails when the oldest hybrid verifier rejects"

# The default N in the script must match the one release_keys.rs documents.
first="$(grep -E '^PQ_SIGNING_FIRST_VERSION_DEFAULT=' "$G" | cut -d= -f2)"
if [ -n "$first" ] && grep -qF "PQ_SIGNING_FIRST_VERSION: &str = \"$first\"" "$HERE/../crates/core/src/bin/commands/update/release_keys.rs"; then
  ok "PQ_SIGNING_FIRST_VERSION ($first) matches release_keys.rs"
else bad "PQ_SIGNING_FIRST_VERSION in the script ($first) does not match release_keys.rs"; fi

# ---- wiring ----
# Comment lines are skipped so prose that names a command cannot stand in for it.
code() { grep -nE "$2" "$1" | grep -vE '^[0-9]+:[[:space:]]*#'; }
code_line() { code "$W" "$1" | head -n1 | cut -d: -f1; }
has() { # file regex name
  if [ -n "$(code "$1" "$2")" ]; then ok "$3"; else bad "$3 (no match for $2)"; fi
}
up="$(code_line 'gh release upload "\$TAG_NAME" \$ASSETS \\$')"
dl="$(code_line "gh release download .*--pattern 'SHA256SUMS\.txt\*'")"
own="$(code_line 'verify-release "\$DRAFT_DIR" --expect "\$EXPECT"')"
gate_l="$(code_line 'bash "\$GATE" run "\$THIS_VERSION" "\$PREV_VERSION" "\$DRAFT_DIR" "\$SIGSET_EXPECT"')"
crates="$(code_line 'name: Publish crates to crates\.io')"
pub="$(code_line '\-\-draft=false')"
if [ -n "$up" ] && [ -n "$dl" ] && [ -n "$own" ] && [ -n "$gate_l" ] && [ -n "$crates" ] && [ -n "$pub" ] \
   && [ "$up" -lt "$dl" ] && [ "$dl" -lt "$own" ] && [ "$own" -lt "$gate_l" ] \
   && [ "$gate_l" -lt "$crates" ] && [ "$crates" -lt "$pub" ]; then
  ok "draft download, both verifiers (with \$DRAFT_DIR), then crates.io, then the un-draft"
else bad "gate wiring: upload=$up download=$dl own=$own prev=$gate_l crates=$crates undraft=$pub"; fi
has "$W" '^[[:space:]]*EXPECT=release$' "the own-binary check expects the release key set by default"
if [ "$(code "$W" '^[[:space:]]*if .*RECOVERY_SIGNATURE.*= true \]; then EXPECT=recovery; fi$' | wc -l)" -eq 1 ] \
   && [ "$(code "$W" 'EXPECT=recovery' | wc -l)" -eq 1 ]; then
  ok "only recovery mode switches the expected key set"
else bad "EXPECT=recovery is set somewhere other than the recovery-mode line"; fi
has "$W" 'PREV_VERSION="\$\(gh api --paginate ' "the previous release is listed with --paginate"
has "$W" '\| bash "\$GATE" predecessor "\$THIS_VERSION"' "the previous release is the real predecessor"
has "$W" 'FIRST_BIN="\$\(fetch "\$\(bash "\$GATE" first\)"\)"' "the oldest hybrid release is fetched"
has "$W" '^[[:space:]]*ASSETS="\$ASSETS SHA256SUMS\.txt\.sigset"' "the uploaded ASSETS include SHA256SUMS.txt.sigset"
has "$W" '^[[:space:]]*run: bash _src/scripts/check-release-keys\.sh _src$' "attach-to-release refuses placeholder keys"
has "$RW" '^[[:space:]]*bash scripts/check-release-keys\.sh$' "release.yml preflight refuses placeholder keys"
has "$RW" 'secrets\.FREENET_RELEASE_PQ_SIGNING_SEED != ' "release.yml preflight checks the PQ seed is present"
FIX='crates/core/src/bin/commands/update/release-keys/fixture'
for bin in ./target/x86_64-unknown-linux-musl/release/freenet ./target/aarch64-unknown-linux-musl/release/freenet \
           ./target/release/freenet ./target/release/freenet.exe _bin/freenet; do
  for role in release recovery; do
    has "$W" "^[[:space:]]*${bin//./\\.} verify-release $FIX/$role --expect $role\$" "per-target: $bin verifies the $role fixture"
  done
done
has "$W" '^[[:space:]]*runs-on: macos-15-intel$' "x86_64 macOS verifies on a native Intel runner"
has "$W" '^[[:space:]]*needs: \[.*verify-x86_64-macos.*\]$' "attach-to-release needs verify-x86_64-macos"
has "$W" '^[[:space:]]*WANT="SHA256SUMS\.txt SHA256SUMS\.txt\.sigset SHA256SUMS\.txt\.sig"$' "Gate B requires all three manifest assets"
has "$W" '^[[:space:]]*WANT="SHA256SUMS\.txt SHA256SUMS\.txt\.sigset"$' "Gate B still requires .sigset in recovery mode"
has "$W" '^[[:space:]]*name: release-signing-dry-run$' "verify-signing-key uploads the release-signed fixture"

# No step of attach-to-release or Gate B may be made non-blocking: that would
# turn every signature gate above into a no-op.
coe="$(awk '/^  (attach-to-release|auto-update-selfupdate-canary|verify-x86_64-macos):$/{f=1;next} /^  [a-z0-9-]+:$/{f=0} f && /^[[:space:]]*continue-on-error:/{print NR}' "$W")"
[ -z "$coe" ] && ok "no continue-on-error in the signature-gated jobs" || bad "continue-on-error at line(s) $coe"

echo "$pass passed, $failn failed"
[ "$failn" -eq 0 ]
