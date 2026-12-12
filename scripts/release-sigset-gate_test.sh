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
[ "$(gate needs-first 0.2.172 0.2.172)" = no ] && ok "previous == oldest hybrid: no extra check" || bad "needs-first 0.2.172"
[ "$(gate needs-first 0.2.173 0.2.172)" = yes ] && ok "previous newer than oldest hybrid: it verifies too" || bad "needs-first 0.2.173"
[ "$(gate needs-first 0.2.171 '')" = no ] && ok "no published hybrid release: no extra check" || bad "needs-first none"

# ---- first-published: the oldest PUBLISHED hybrid release ----
fp() { # want tags...
  local want="$1" out; shift
  out="$(printf '%s\n' "$@" | FIRST=0.2.172 gate first-published)"
  [ "$out" = "$want" ] && ok "oldest published hybrid release of [$*] is ${want:-none}" || bad "first-published [$*]: got '$out' want '$want'"
}
fp 0.2.172 v0.2.174 v0.2.173 v0.2.172 v0.2.171
fp 0.2.173 v0.2.175 v0.2.173 v0.2.171        # 0.2.172 pulled: the next one
fp ""      v0.2.171 v0.2.170
fp 0.2.180 v0.2.180 v0.3.0 nightly v0.2.172-rc1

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
if runs 0.2.175 0.2.174 "$tmp/d" release "$tmp/good" 0.2.173 "$tmp/first" && grep -qx "first:verify-release $tmp/d --expect release" "$tmp/calls"; then
  ok "run also verifies with the oldest hybrid release"; else bad "oldest hybrid release not checked"; fi
runs 0.2.175 0.2.174 "$tmp/d" release "$tmp/good" && bad "run passed without the oldest hybrid release" || ok "run fails without the oldest hybrid release"
runs 0.2.175 0.2.174 "$tmp/d" release "$tmp/good" 0.2.173 "$tmp/missing" && bad "run passed without the oldest hybrid binary" || ok "run fails without the oldest hybrid binary"
runs 0.2.175 0.2.174 "$tmp/d" release "$tmp/good" 0.2.173 "$tmp/firstbad" && bad "run passed when the oldest hybrid verifier rejected" || ok "run fails when the oldest hybrid verifier rejects"
if runs 0.2.174 0.2.173 "$tmp/d" release "$tmp/good" 0.2.173 "$tmp/firstbad" && ! grep -q firstbad "$tmp/calls"; then
  ok "run does not re-verify when the previous release IS the oldest hybrid one"; else bad "needless oldest-hybrid check"; fi

# ---- fixture-manifest ----
FX="$HERE/../crates/core/src/bin/commands/update/release-keys/fixture"
fm() { # want_rc content name
  printf '%b' "$2" > "$tmp/m"
  if gate fixture-manifest "$tmp/m" >/dev/null 2>&1; then rc=0; else rc=1; fi
  [ "$rc" -eq "$1" ] && ok "fixture-manifest: $3" || bad "fixture-manifest $3: rc=$rc"
}
Z="$(printf '0%.0s' $(seq 64))"
for role in release recovery; do
  gate fixture-manifest "$FX/$role/SHA256SUMS.txt" >/dev/null 2>&1 && ok "fixture-manifest: the committed $role fixture passes" || bad "committed $role fixture refused"
done
fm 0 "$Z  release-signature-fixture-not-installable\n" "one fixture line passes"
fm 1 "$Z  freenet-x86_64-unknown-linux-musl.tar.gz\n" "a real asset name is refused"
fm 1 "$Z  release-signature-fixture-not-installable\n$Z  freenet.exe\n" "a real asset after the fixture line is refused"
fm 1 "$Z  release-signature-fixture-not-installable" "a missing final newline is refused"
fm 1 "" "an empty manifest is refused"
fm 1 "$Z  release-signature-fixture-not-installable-x\n" "a near-miss name is refused"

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
dl="$(code_line "^[[:space:]]*gh release download \"\\\$TAG_NAME\" --pattern 'SHA256SUMS\.txt\*' \\\\\$")"
own="$(code_line 'verify-release "\$DRAFT_DIR" --expect release$')"
gate_l="$(code_line 'bash "\$GATE" run "\$THIS_VERSION" "\$PREV_VERSION" "\$DRAFT_DIR" release \\$')"
crates="$(code_line '^[[:space:]]*- name: Publish crates to crates\.io$')"
pub="$(code_line '^[[:space:]]+--draft=false \\$')"
if [ -n "$up" ] && [ -n "$dl" ] && [ -n "$own" ] && [ -n "$gate_l" ] && [ -n "$crates" ] && [ -n "$pub" ] \
   && [ "$up" -lt "$dl" ] && [ "$dl" -lt "$own" ] && [ "$own" -lt "$gate_l" ] \
   && [ "$gate_l" -lt "$crates" ] && [ "$crates" -lt "$pub" ]; then
  ok "draft download, both verifiers (with \$DRAFT_DIR), then crates.io, then the un-draft"
else bad "gate wiring: upload=$up download=$dl own=$own prev=$gate_l crates=$crates undraft=$pub"; fi
has "$W" '^[[:space:]]*gh api --paginate "repos/\$\{\{ github\.repository \}\}/releases\?per_page=100" \\$' "the releases are listed with --paginate"
has "$W" '^[[:space:]]*PREV_VERSION="\$\(bash "\$GATE" predecessor "\$THIS_VERSION" < "\$TAGS"\)"$' "predecessor comes from the release list"
has "$W" '^[[:space:]]*FIRST_VERSION="\$\(bash "\$GATE" first-published < "\$NON_DRAFT"\)"$' "the oldest hybrid release comes from the non-draft list"
has "$W" '^[[:space:]]*--jq .\.\[\] \| select\(\.draft==false\) \| "\\\(\.tag_name\) \\\(\.prerelease\)". > "\$RELEASES"$' "one listing of every non-draft release with its prerelease flag"
has "$W" "^[[:space:]]*awk '\\\$2 == \"false\" \\{print \\\$1\\}' \"\\\$RELEASES\" > \"\\\$TAGS\"\$" "the predecessor list excludes prereleases"
has "$W" "^[[:space:]]*cut -d' ' -f1 \"\\\$RELEASES\" > \"\\\$NON_DRAFT\"\$" "the oldest-hybrid list keeps prereleases"
has "$W" '^[[:space:]]*FIRST_ARGS=\("\$FIRST_VERSION" "\$\(fetch "\$FIRST_VERSION"\)"\)$' "the oldest hybrid release is fetched"
has "$W" '^[[:space:]]*\|\| \{ echo "::error::could not download v\$1.s freenet-x86_64-unknown-linux-musl\.tar\.gz" >&2; return 1; \}$' "fetch() reports a failed download"
has "$W" '^[[:space:]]*bash scripts/release-sigset-gate\.sh fixture-manifest "\$m"$' "the ceremony job refuses non-fixture manifests"
has "$W" '^[[:space:]]*ASSETS="\$ASSETS SHA256SUMS\.txt\.sigset"$' "the uploaded ASSETS include SHA256SUMS.txt.sigset"
has "$W" '^[[:space:]]*run: bash _src/scripts/check-release-keys\.sh _src$' "attach-to-release refuses placeholder keys"
has "$RW" '^[[:space:]]*bash scripts/check-release-keys\.sh$' "release.yml preflight refuses placeholder keys"
has "$RW" "^[[:space:]]*FREENET_RELEASE_PQ_SIGNING_SEED_PRESENT: \\\$\\{\\{ secrets\.FREENET_RELEASE_PQ_SIGNING_SEED != '' \\}\\}\$" "release.yml preflight checks the PQ seed is present"
FIX='crates/core/src/bin/commands/update/release-keys/fixture'
for bin in ./target/x86_64-unknown-linux-musl/release/freenet ./target/aarch64-unknown-linux-musl/release/freenet \
           ./target/release/freenet ./target/release/freenet.exe _bin/freenet; do
  for role in release recovery; do
    has "$W" "^[[:space:]]*${bin//./\\.} verify-release $FIX/$role --expect $role\$" "per-target: $bin verifies the $role fixture"
  done
done
has "$W" '^[[:space:]]*runs-on: macos-15-intel$' "x86_64 macOS verifies on a native Intel runner"
has "$W" '^[[:space:]]*needs: \[.*verify-x86_64-macos.*\]$' "attach-to-release needs verify-x86_64-macos"
has "$W" '^[[:space:]]*for want in SHA256SUMS\.txt SHA256SUMS\.txt\.sigset SHA256SUMS\.txt\.sig SHA256SUMS\.txt\.sshsig; do$' "Gate B requires all four manifest assets"
has "$W" '^[[:space:]]*name: unsigned-release-assets$' "a failed signing step keeps the unsigned assets for manual recovery"
keep="$(awk '/- name: Keep the unsigned release assets for manual recovery signing$/{f=1} f && /^[[:space:]]*overwrite: true$/{print "yes"; exit} f && /^      - name:/ && !/Keep the unsigned/{exit}' "$W")"
[ "$keep" = yes ] && ok "the unsigned-assets artifact is overwritten on a re-run attempt" || bad "the unsigned-assets artifact lacks overwrite: true"
has "$W" '^[[:space:]]*sha256sum SHA256SUMS\.txt$' "the build log prints the manifest's sha256 for the manual runbook"
has "$W" '^[[:space:]]*name: release-signing-dry-run$' "verify-signing-key uploads the release-signed fixture"

# Nothing that verifies a signature may be made non-blocking or conditional.
# Jobs: the build jobs that verify the fixtures, attach-to-release, Gate B.
# Steps: every step that runs verify-release, the release-key and signing
# gates, and Gate A / Gate B themselves. (The canary wiring table also pins
# several of these; this list is the signature gate's own.)
neutered() { # prints "line: reason" for every violation
  awk -v gated="$1" '
    function flush() {
      if (inblock && job ~ "^(" gated ")$" && (blk ~ /verify-release/ || blk ~ /name: (Refuse placeholder release keys|Verify the draft.s signature set|Auto-update pre-flight canary|Published release lists the hybrid signature set|Previous release self-updates to this release)/)) {
        if (blk ~ /\n[ ]+if:/) print start ": if: on " name
        if (blk ~ /\n[ ]+continue-on-error:/) print start ": continue-on-error on " name
      }
      inblock = 0; blk = ""
    }
    /^  [a-z0-9_-]+:$/ { flush(); job = $1; sub(":", "", job); next }
    /^    continue-on-error:/ && job ~ "^(" gated ")$" { print NR ": job-level continue-on-error in " job }
    /^      - / { flush(); inblock = 1; start = NR; name = $0 }
    inblock { blk = blk "\n" $0 }
    END { flush() }
  ' "$2"
}
GATED='build-x86_64-linux|build-arm64-linux|build-arm64-macos|build-x86_64-windows|verify-x86_64-macos|attach-to-release|auto-update-selfupdate-canary'
v="$(neutered "$GATED" "$W")"
[ -z "$v" ] && ok "no signature gate is conditional or continue-on-error" || bad "neutered signature gate(s): $v"
# The check must be able to go red: mutate a copy three ways.
for m in 'verify-release crates|        continue-on-error: true' \
         "name: Verify the draft's signature set with this release's binary|        if: always()" \
         'name: Auto-update pre-flight canary (blocks publish)|        if: false'; do
  anchor="${m%%|*}"; ins="${m#*|}"
  awk -v a="$anchor" -v ins="$ins" '{print} index($0, a) && !done && /^      - /{print ins; done=1} index($0, a) && !done && !/^      - /{hold=1}' "$W" > "$tmp/mut.yml"
  if ! grep -qF "$ins" "$tmp/mut.yml"; then
    # anchor is inside a run block: insert the key right after that step's `- name:` line.
    awk -v a="$anchor" -v ins="$ins" '/^      - /{last=NR} {lines[NR]=$0} index($0, a) && !hit {hit=last} END{for(i=1;i<=NR;i++){print lines[i]; if(i==hit) print ins}}' "$W" > "$tmp/mut.yml"
  fi
  [ -n "$(neutered "$GATED" "$tmp/mut.yml")" ] && ok "mutation caught: $ins near '$anchor'" || bad "mutation NOT caught: $ins near '$anchor'"
done
awk '{print} /^  attach-to-release:$/{print "    continue-on-error: true"}' "$W" > "$tmp/mut.yml"
[ -n "$(neutered "$GATED" "$tmp/mut.yml")" ] && ok "mutation caught: job-level continue-on-error" || bad "job-level continue-on-error not caught"
# The release-list split, run with the workflow's own two lines: a release
# pulled by marking it prerelease stays the oldest hybrid release, but is never
# a predecessor; a draft is in neither (the jq filter drops it).
split_lines="$(grep -E "^[[:space:]]*(awk '\\\$2 == \"false\"|cut -d' ' -f1 \"\\\$RELEASES\")" "$W")"
if [ "$(wc -l <<<"$split_lines")" -eq 2 ]; then
  RELEASES="$tmp/rel"; TAGS="$tmp/tags"; NON_DRAFT="$tmp/nd"
  printf '%s\n' "v0.2.175 false" "v0.2.174 false" "v0.2.173 true" "v0.2.172 true" "v0.2.171 false" > "$RELEASES"
  eval "$split_lines"
  p="$(gate predecessor 0.2.176 < "$TAGS")"; f="$(gate first-published < "$NON_DRAFT")"
  [ "$p" = 0.2.175 ] && [ "$f" = 0.2.172 ] && [ "$(gate predecessor 0.2.175 < "$TAGS")" = 0.2.174 ] \
    && [ "$(gate predecessor 0.2.174 < "$TAGS")" = 0.2.171 ] \
    && ok "a prerelease-pulled release is the oldest hybrid release but never the predecessor" \
    || bad "release-list split: predecessor=$p first=$f"
else bad "could not find the workflow's two release-list split lines"; fi

# The Intel macOS job runs only on release tags, and attach-to-release only there too.
mac_if="$(awk '/^  verify-x86_64-macos:$/{f=1;next} /^  [a-z0-9_-]+:$/{f=0} f && /^    if:/{print}' "$W")"
[ "$mac_if" = "    if: startsWith(github.ref, 'refs/tags/v')" ] && ok "verify-x86_64-macos runs only for release tags" || bad "verify-x86_64-macos if: '$mac_if'"

echo "$pass passed, $failn failed"
[ "$failn" -eq 0 ]
