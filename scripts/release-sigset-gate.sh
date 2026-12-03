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
# Once the previous release is newer than the OLDEST hybrid release (the lowest
# non-draft version >= PQ_SIGNING_FIRST_VERSION, prereleases included), that release's
# binary verifies the draft too: nodes still on it update straight to this
# release, and its verifier is the one furthest from this tree's.
#
# After a key set is lost and replaced (docs/RELEASING.md, "Rotation after a
# loss"), a release signed only by the NEW key set fails this gate on purpose,
# because the older binaries do not trust it. Releases stay signed by the
# recovery key set until PQ_SIGNING_FIRST_VERSION is raised to the first release that trusts
# the new set, which is a deliberate decision to stop protecting older nodes.
#
# Usage:
#   predecessor <this_version>          < tag names, one per line
#       the highest X.Y.Z below <this_version> (the release nodes update FROM).
#   first-published                     < tag names, one per line
#       the lowest X.Y.Z >= PQ_SIGNING_FIRST_VERSION, or nothing. The workflow
#       feeds it every NON-DRAFT release, prereleases included: a release
#       pulled by marking it prerelease may still have installs. A release
#       turned back into a draft drops out of the check.
#   decide <this_version> <prev_version>
#       `verify` or `skip`; exits 1 if it would have to skip when not allowed.
#   needs-first <prev_version> <first_published>
#       `yes` when the oldest hybrid release must verify too, else `no`.
#   first
#       PQ_SIGNING_FIRST_VERSION.
#   run <this> <prev> <draft_dir> <release|recovery> <prev_bin> [<first_version> <first_bin>]
#   signing-mode <dispatch_input>       < the release tag's annotation message
#       `true` for recovery signing (dispatch input `true`, or a
#       `Freenet-Release-Signing: recovery` line in the tag), else `false`.
#   sig-policy <recovery true|false> <ed25519_key_present true|false>
#       `sign` or `skip` for SHA256SUMS.txt.sig; exits 1 when a normal release
#       has no Ed25519 key.
#   recovery-upload <tag> <repo> <asset>...
#       recovery mode upload, run where the locally built SHA256SUMS.txt is.
#       Prints its sha256 (and records manifest_sha256 in $GITHUB_OUTPUT).
#       Pass 1, no .sigset on the draft: uploads the assets (plus
#       SHA256SUMS.txt.sig when present), records awaiting_offline_sigset=true
#       and exits 1 so the run stops for offline signing.
#       Pass 2, the draft holds a .sigset: exits 0 only if the draft's
#       SHA256SUMS.txt is byte-for-byte the local one (cmp), else exits 1.
#   fixture-manifest <SHA256SUMS.txt>
#       exits 1 unless every line names only the non-installable fixture asset.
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

first_published() {
  local tag v best=""
  while IFS= read -r tag; do
    v="${tag#v}"
    is_semver "$v" || continue
    version_lt "$v" "$PQ_SIGNING_FIRST_VERSION" && continue
    if [ -z "$best" ] || version_lt "$v" "$best"; then best="$v"; fi
  done
  echo "$best"
}

needs_first() { # <prev> <first_published>
  if [ -n "$2" ] && version_lt "$2" "$1"; then echo yes; else echo no; fi
}

signing_mode() { # <dispatch input>; tag message on stdin
  local msg
  msg="$(cat)"
  if [ "$1" = true ] || grep -qxE '[[:space:]]*Freenet-Release-Signing:[[:space:]]*recovery[[:space:]]*' <<<"$msg"; then
    echo true
  else
    echo false
  fi
}

sig_policy() { # <recovery> <key present>
  if [ "$2" = true ]; then echo sign; return 0; fi
  if [ "$1" = true ]; then
    echo "::warning title=NO SHA256SUMS.txt.sig::FREENET_RELEASE_SIGNING_KEY is not set and this is a RECOVERY release, so SHA256SUMS.txt.sig will NOT be published. Nodes older than #6564, the install scripts, gateway-auto-update.sh and the Docker builds cannot install this release." >&2
    echo skip
    return 0
  fi
  echo "::error::FREENET_RELEASE_SIGNING_KEY is not set; refusing to publish an unsigned release." >&2
  return 1
}

recovery_upload() { # <tag> <repo> <asset>...
  local tag="$1" repo="$2" names sum; shift 2
  [ -s SHA256SUMS.txt ] || { echo "::error::RECOVERY: no locally built SHA256SUMS.txt" >&2; return 1; }
  sum="$(sha256sum SHA256SUMS.txt | cut -d' ' -f1)"
  if [ -n "${GITHUB_OUTPUT:-}" ]; then echo "manifest_sha256=$sum" >> "$GITHUB_OUTPUT"; fi
  echo "sha256 of the locally built SHA256SUMS.txt: $sum"
  names="$(gh release view "$tag" --repo "$repo" --json assets --jq '.assets[].name')"
  if grep -qxF SHA256SUMS.txt.sigset <<<"$names"; then
    # Pass 2. The offline signature covers the DRAFT's manifest; it must be
    # byte-for-byte the one this run built, or the signer signed something CI
    # did not produce.
    local d
    d="$(mktemp -d)"
    gh release download "$tag" --repo "$repo" --pattern SHA256SUMS.txt --dir "$d" \
      || { echo "::error::RECOVERY: could not download the draft's SHA256SUMS.txt" >&2; return 1; }
    if ! cmp -s "$d/SHA256SUMS.txt" SHA256SUMS.txt; then
      echo "::error title=RECOVERY: manifest mismatch::The draft's SHA256SUMS.txt (sha256 $(sha256sum "$d/SHA256SUMS.txt" | cut -d' ' -f1)) is not the one this run built ($sum). Do not publish. Delete the draft's assets and start the recovery again." >&2
      return 1
    fi
    echo "::warning::RECOVERY: the draft already holds SHA256SUMS.txt.sigset, and its SHA256SUMS.txt is the one this run built; uploading nothing."
    return 0
  fi
  local assets=("$@")
  if [ -s SHA256SUMS.txt.sig ]; then
    assets+=(SHA256SUMS.txt.sig)
  else
    echo "::warning::RECOVERY: uploading WITHOUT SHA256SUMS.txt.sig."
  fi
  gh release upload "$tag" "${assets[@]}" --repo "$repo" --clobber
  if [ -n "${GITHUB_OUTPUT:-}" ]; then echo "awaiting_offline_sigset=true" >> "$GITHUB_OUTPUT"; fi
  echo "::error title=RECOVERY: sign offline, then re-run::Assets are on draft $tag without a signature set. The manifest this run built has sha256 $sum. Offline: download SHA256SUMS.txt from the draft, CHECK its sha256 is $sum, run 'freenet-release-sign sign --seed-file <recovery seed> --derive-ed25519 --manifest SHA256SUMS.txt --keyset recovery-keyset.bin --out SHA256SUMS.txt.sigset', upload it with 'gh release upload $tag SHA256SUMS.txt.sigset', then use 'Re-run failed jobs' on THIS run. See docs/RELEASING.md, 'Recovery signing'."
  return 1
}

fixture_manifest() { # <file>
  local f="$1" n=0 line
  [ -s "$f" ] || { echo "::error::$f is missing or empty" >&2; return 1; }
  while IFS= read -r line || [ -n "$line" ]; do
    n=$((n + 1))
    if ! [[ "$line" =~ ^[0-9a-f]{64}\ \ release-signature-fixture-not-installable$ ]]; then
      echo "::error::$f line $n names something other than the non-installable fixture asset; refusing to sign it with the release keys." >&2
      return 1
    fi
  done < "$f"
  # A missing final newline would make a manifest the tooling parses differently.
  [ "$(tail -c1 "$f" | od -An -tx1 | tr -d ' ')" = 0a ] || { echo "::error::$f does not end with a newline" >&2; return 1; }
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
  local this="$1" prev="$2" dir="$3" expect="$4" bin="$5" first="${6:-}" first_bin="${7:-}" decision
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
  if [ -z "$first" ]; then
    # The previous release passed `decide`, so it is itself >= the constant.
    if version_lt "$PQ_SIGNING_FIRST_VERSION" "$prev"; then
      echo "::error::release-sigset-gate: v$prev is newer than $PQ_SIGNING_FIRST_VERSION but no oldest hybrid release was given" >&2
      return 1
    fi
    return 0
  fi
  if [ "$(needs_first "$prev" "$first")" = yes ]; then
    verify_with "$first" "$first_bin" "$dir" "$expect"
  fi
}

case "${1:-}" in
  predecessor) shift; [ "$#" -eq 1 ] || { echo "usage: $0 predecessor <this>" >&2; exit 2; }; predecessor "$@" ;;
  first-published) shift; [ "$#" -eq 0 ] || { echo "usage: $0 first-published" >&2; exit 2; }; first_published ;;
  decide) shift; [ "$#" -eq 2 ] || { echo "usage: $0 decide <this> <prev>" >&2; exit 2; }; decide "$@" ;;
  needs-first) shift; [ "$#" -eq 2 ] || { echo "usage: $0 needs-first <prev> <first_published>" >&2; exit 2; }; needs_first "$@" ;;
  first) echo "$PQ_SIGNING_FIRST_VERSION" ;;
  run) shift; { [ "$#" -eq 5 ] || [ "$#" -eq 7 ]; } || { echo "usage: $0 run <this> <prev> <dir> <release|recovery> <prev_bin> [<first_version> <first_bin>]" >&2; exit 2; }; run "$@" ;;
  signing-mode) shift; [ "$#" -eq 1 ] || { echo "usage: $0 signing-mode <dispatch_input>" >&2; exit 2; }; signing_mode "$@" ;;
  sig-policy) shift; [ "$#" -eq 2 ] || { echo "usage: $0 sig-policy <recovery> <key_present>" >&2; exit 2; }; sig_policy "$@" ;;
  recovery-upload) shift; [ "$#" -ge 3 ] || { echo "usage: $0 recovery-upload <tag> <repo> <asset>..." >&2; exit 2; }; recovery_upload "$@" ;;
  fixture-manifest) shift; [ "$#" -eq 1 ] || { echo "usage: $0 fixture-manifest <file>" >&2; exit 2; }; fixture_manifest "$@" ;;
  *) echo "usage: $0 predecessor|first-published|decide|needs-first|first|run|signing-mode|sig-policy|recovery-upload|fixture-manifest ..." >&2; exit 2 ;;
esac
