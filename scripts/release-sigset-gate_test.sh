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

# ---- signing-mode ----
sm() { # want input message name
  local out; out="$(printf '%s' "$3" | gate signing-mode "$2")"
  [ "$out" = "$1" ] && ok "signing-mode: $4" || bad "signing-mode $4: got $out"
}
sm false ""    "Release v0.2.180"                                              "plain tag push is a normal release"
sm false false $'Release v0.2.180\n\nFreenet-Release-Signing: normal'          "another trailer value is normal"
sm false false "Release v0.2.180 mentions Freenet-Release-Signing: recovery"   "the trailer must be its own line"
sm true  false $'Release v0.2.180\n\nFreenet-Release-Signing: recovery'        "the tag trailer selects recovery"
sm true  true  ""                                                              "the dispatch input selects recovery"
[ "$(printf 'Release v1.2.3\n\nFreenet-Release-Signing: recovery\n' | gate signing-mode false)" = true ] \
  && ok "the trailer release.yml writes (git tag -m X -m Y) selects recovery" || bad "release.yml trailer not recognised"

# ---- sig-policy (the Ed25519 .sig) ----
[ "$(gate sig-policy false true 2>/dev/null)" = sign ] && ok "sig-policy: normal release with the key signs" || bad "sig-policy normal+key"
[ "$(gate sig-policy true true 2>/dev/null)" = sign ] && ok "sig-policy: recovery release with the key still signs .sig" || bad "sig-policy recovery+key"
out="$(gate sig-policy true false 2>&1)"; rc=$?
[ "$rc" -eq 0 ] && [[ "$out" == *skip* ]] && [[ "$out" == *"::warning"* ]] && ok "sig-policy: recovery without the key exits 0 with a warning" || bad "sig-policy recovery-no-key: rc=$rc $out"
gate sig-policy false false >/dev/null 2>&1 && bad "sig-policy: normal release without the key passed" || ok "sig-policy: normal release without the key fails"

# ---- recovery-upload, against a fake gh ----
fake="$tmp/fakebin"; mkdir -p "$fake"
cat > "$fake/gh" <<'GH'
#!/bin/bash
echo "gh $*" >> "$GH_LOG"
case "$1 $2" in
  "release view") printf '%s\n' $DRAFT_ASSETS ;;
  "release upload") exit "${UPLOAD_RC:-0}" ;;
  "release download")
    [ -n "${DRAFT_MANIFEST:-}" ] || exit 1
    dir=.; while [ $# -gt 0 ]; do [ "$1" = --dir ] && dir="$2"; shift; done
    printf '%s' "$DRAFT_MANIFEST" > "$dir/SHA256SUMS.txt" ;;
esac
GH
chmod +x "$fake/gh"
LOCAL_MANIFEST="$(printf '%064d  a.tar.gz\n' 1)"
ru() { # draft_assets upload_rc with_sig draft_manifest; runs in a fresh dir
  local d="$tmp/ru.$RANDOM"; mkdir -p "$d"; : > "$tmp/ghlog"; : > "$d/out"
  printf '%s\n' "$LOCAL_MANIFEST" > "$d/SHA256SUMS.txt"
  [ "$3" = yes ] && printf 'sig' > "$d/SHA256SUMS.txt.sig"
  (cd "$d" && PATH="$fake:$PATH" GH_LOG="$tmp/ghlog" DRAFT_ASSETS="$1" UPLOAD_RC="$2" DRAFT_MANIFEST="$4" \
     GITHUB_OUTPUT="$d/out" bash "$G" recovery-upload v0.2.180 o/r a.tar.gz SHA256SUMS.txt > "$d/log" 2>&1)
  RU_RC=$?; RU_OUT="$d/out"; RU_LOG="$d/log"; RU_SUM="$(sha256sum "$d/SHA256SUMS.txt" | cut -d' ' -f1)"
}
ru "a.tar.gz SHA256SUMS.txt SHA256SUMS.txt.sigset" 0 yes "$LOCAL_MANIFEST"$'\n'
[ "$RU_RC" -eq 0 ] && ! grep -q "release upload" "$tmp/ghlog" && ! grep -q awaiting "$RU_OUT" \
  && ok "recovery-upload pass 2: the draft's manifest is this run's; exits 0 and uploads nothing" || bad "recovery-upload pass 2 match: rc=$RU_RC $(cat "$tmp/ghlog")"
ru "a.tar.gz SHA256SUMS.txt SHA256SUMS.txt.sigset" 0 yes "$(printf '%064d  a.tar.gz' 2)"$'\n'
[ "$RU_RC" -eq 1 ] && ! grep -q "release upload" "$tmp/ghlog" && grep -q "manifest mismatch" "$RU_LOG" \
  && ok "recovery-upload pass 2: a draft manifest that differs from this run's fails" || bad "recovery-upload pass 2 mismatch: rc=$RU_RC"
ru "a.tar.gz SHA256SUMS.txt SHA256SUMS.txt.sigset" 0 yes "$LOCAL_MANIFEST"
[ "$RU_RC" -eq 1 ] && ok "recovery-upload pass 2: a one-byte difference (missing newline) fails" || bad "recovery-upload pass 2 near-miss passed"
ru "a.tar.gz SHA256SUMS.txt SHA256SUMS.txt.sigset" 0 yes ""
[ "$RU_RC" -eq 1 ] && ok "recovery-upload pass 2: an unreadable draft manifest fails" || bad "recovery-upload pass 2 download failure passed"
ru "a.tar.gz" 0 yes ""
[ "$RU_RC" -eq 1 ] && grep -qx "gh release upload v0.2.180 a.tar.gz SHA256SUMS.txt SHA256SUMS.txt.sig --repo o/r --clobber" "$tmp/ghlog" \
  && grep -qx "awaiting_offline_sigset=true" "$RU_OUT" && grep -qx "manifest_sha256=$RU_SUM" "$RU_OUT" \
  && grep -q "sha256 $RU_SUM" "$RU_LOG" \
  && ok "recovery-upload pass 1: uploads with .sig, prints and records the manifest sha256, records the wait, exits 1" || bad "recovery-upload with sig: rc=$RU_RC $(cat "$tmp/ghlog")"
ru "" 0 no ""
[ "$RU_RC" -eq 1 ] && grep -qx "gh release upload v0.2.180 a.tar.gz SHA256SUMS.txt --repo o/r --clobber" "$tmp/ghlog" \
  && grep -qx "awaiting_offline_sigset=true" "$RU_OUT" \
  && ok "recovery-upload pass 1: uploads without .sig when there is none, exits 1" || bad "recovery-upload no sig: rc=$RU_RC $(cat "$tmp/ghlog")"
ru "" 1 yes ""
[ "$RU_RC" -ne 0 ] && ! grep -q awaiting "$RU_OUT" \
  && ok "recovery-upload: a failed upload does not claim to be waiting (the failure notice still fires)" || bad "recovery-upload failed upload: rc=$RU_RC out=$(cat "$RU_OUT")"

# ---- reproducible packaging (what makes the pass-2 cmp meaningful) ----
pk() { # <dir> <touch time>: lay out fake artifacts, package, print the manifest
  local d="$1"; mkdir -p "$d"
  for x in x86_64-linux arm64-linux arm64-macos x86_64-macos; do
    mkdir -p "$d/artifacts/$x-freenet" "$d/artifacts/$x-fdev"
    printf 'freenet %s' "$x" > "$d/artifacts/$x-freenet/freenet"; printf 'fdev %s' "$x" > "$d/artifacts/$x-fdev/fdev"
    chmod 755 "$d/artifacts/$x-freenet/freenet"
  done
  mkdir -p "$d/artifacts/x86_64-windows-freenet" "$d/artifacts/x86_64-windows-fdev" "$d/artifacts/macos-dmg"
  printf 'exe' > "$d/artifacts/x86_64-windows-freenet/freenet.exe"; printf 'fexe' > "$d/artifacts/x86_64-windows-fdev/fdev.exe"
  printf 'dmg' > "$d/artifacts/macos-dmg/Freenet-1.dmg"
  find "$d/artifacts" -exec touch -d "$2" {} +
  (cd "$d" && bash "$HERE/package-release-assets.sh" 1700000000 >/dev/null 2>&1 && sha256sum *.tar.gz *.zip *.exe *.dmg)
}
m1="$(pk "$tmp/pk1" '2020-01-01 00:00')"; sleep 1; m2="$(TZ=Asia/Tokyo pk "$tmp/pk2" '2024-06-01 12:34')"
[ -n "$m1" ] && [ "$(wc -l <<<"$m1")" -eq 13 ] && [ "$m1" = "$m2" ] \
  && ok "packaging is reproducible: different artifact times and time zones give an identical manifest" || bad "packaging is not reproducible"
[ "$(tar -tvzf "$tmp/pk1/freenet-x86_64-unknown-linux-musl.tar.gz" | cut -c1-10)" = "-rwxr-xr-x" ] \
  && ok "packaging keeps the binary executable" || bad "packaging lost the executable bit"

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
own="$(code_line 'verify-release "\$DRAFT_DIR" --expect "\$EXPECT"$')"
gate_l="$(code_line 'bash "\$GATE" run "\$THIS_VERSION" "\$PREV_VERSION" "\$DRAFT_DIR" "\$SIGSET_EXPECT" \\$')"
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
has "$W" '^[[:space:]]*WANT="SHA256SUMS\.txt SHA256SUMS\.txt\.sigset SHA256SUMS\.txt\.sig"$' "Gate B requires all three manifest assets"
has "$W" '^[[:space:]]*name: unsigned-release-assets$' "a failed signing step keeps the unsigned assets for manual recovery"
keep="$(awk '/- name: Keep the unsigned release assets for manual recovery signing$/{f=1} f && /^[[:space:]]*overwrite: true$/{print "yes"; exit} f && /^      - name:/ && !/Keep the unsigned/{exit}' "$W")"
[ "$keep" = yes ] && ok "the unsigned-assets artifact is overwritten on a re-run attempt" || bad "the unsigned-assets artifact lacks overwrite: true"
has "$W" '^[[:space:]]*sha256sum SHA256SUMS\.txt$' "the build log prints the manifest's sha256 for the manual runbook"
has "$W" '^[[:space:]]*bash _src/scripts/release-sigset-gate\.sh recovery-upload "\$TAG_NAME" "\$\{\{ github\.repository \}\}" \$ASSETS$' "recovery uploads go through the tested script"
has "$W" '^[[:space:]]*if \[ "\$\(bash _src/scripts/release-sigset-gate\.sh sig-policy "\$\{RECOVERY_SIGNATURE:-false\}" "\$KEY_PRESENT" \|\| true\)" = skip \]; then$' "the .sig decision goes through the tested script"
has "$W" '^[[:space:]]*MODE="\$\(bash _src/scripts/release-sigset-gate\.sh signing-mode "\$\{DISPATCH_RECOVERY:-false\}" <<<"\$MSG"\)"$' "the signing mode goes through the tested script"
has "$W" '^[[:space:]]*run: bash _src/scripts/package-release-assets\.sh "\$\(git -C _src log -1 --format=%ct\)"$' "release assets are packaged reproducibly"
has "$W" "^[[:space:]]*needs\.attach-to-release\.outputs\.awaiting_offline_sigset != 'true' &&\$" "the failure notice skips the deliberate recovery stop"
has "$W" "^[[:space:]]*if: always\(\) && startsWith\(github\.ref, 'refs/tags/v'\) && needs\.attach-to-release\.outputs\.awaiting_offline_sigset == 'true'\$" "the deliberate recovery stop posts an awaiting-signature notice"
has "$W" '^[[:space:]]*manifest_sha256: \$\{\{ steps\.upload\.outputs\.manifest_sha256 \}\}$' "the notice gets the manifest sha256"
has "$W" '^[[:space:]]*EXPECT=release$' "the own-binary check expects the release key set by default"
if [ "$(code "$W" '^[[:space:]]*if \[ "\$\{RECOVERY_SIGNATURE:-false\}" = true \]; then EXPECT=recovery; fi$' | wc -l)" -eq 1 ] \
   && [ "$(code "$W" 'EXPECT=recovery' | wc -l)" -eq 1 ]; then
  ok "only recovery mode switches the expected key set"
else bad "EXPECT=recovery is set somewhere other than the recovery-mode line"; fi
has "$W" '^[[:space:]]*WANT="SHA256SUMS\.txt SHA256SUMS\.txt\.sigset"$' "Gate B still requires .sigset in recovery mode"
has "$RW" '^[[:space:]]*git tag -a "v\$VERSION" -m "Release v\$VERSION" -m "Freenet-Release-Signing: recovery"$' "release.yml marks a recovery tag"
has "$RW" '^[[:space:]]*RECOVERY_INPUT: \$\{\{ inputs\.recovery_signature \}\}$' "release.yml reads its recovery input in the mode step"
[ "$(grep -c 'inputs\.recovery_signature' "$RW")" -eq 1 ] && ok "release.yml reads inputs.recovery_signature only once" || bad "release.yml reads inputs.recovery_signature more than once"
has "$RW" '^[[:space:]]*if \[ "\$FREENET_RELEASE_SIGNING_KEY_PRESENT" != "true" \] && \[ "\$RECOVERY_SIGNATURE" = true \]; then$' "release.yml lets a recovery cut run without the Ed25519 key"
has "$RW" '^[[:space:]]*elif \[ "\$FREENET_RELEASE_PQ_SIGNING_SEED_PRESENT" != "true" \]; then$' "release.yml requires the PQ seed except in recovery"
sign_l="$(code_line '^[[:space:]]*- name: Sign SHA256SUMS\.txt \(ed25519\)$')"
mode_l="$(code_line '^[[:space:]]*- name: Resolve the signing mode$')"
[ -n "$mode_l" ] && [ -n "$sign_l" ] && [ "$mode_l" -lt "$sign_l" ] && ok "the signing mode is resolved before anything is signed" || bad "signing mode at $mode_l, signing at $sign_l"
has "$W" '^[[:space:]]*name: release-signing-dry-run$' "verify-signing-key uploads the release-signed fixture"

# Nothing that verifies a signature may be made non-blocking or conditional.
# Jobs: the build jobs that verify the fixtures, attach-to-release, Gate B.
# Steps: every step that runs verify-release, the release-key and signing
# gates, and Gate A / Gate B themselves. (The canary wiring table also pins
# several of these; this list is the signature gate's own.)
neutered() { # prints "line: reason" for every violation
  awk -v gated="$1" '
    function flush() {
      if (inblock && job ~ "^(" gated ")$" && (blk ~ /verify-release/ || blk ~ /name: (Refuse placeholder release keys|Resolve the signing mode|Verify the draft.s signature set|Auto-update pre-flight canary|Published release lists the hybrid signature set|Previous release self-updates to this release)/)) {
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
