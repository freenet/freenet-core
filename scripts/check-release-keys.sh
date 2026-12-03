#!/usr/bin/env bash
# Release preflight (#6564): refuse to release while the hybrid release key sets
# baked into the binary are the PUBLIC placeholders.
#
# Until the real key sets exist, crates/core/src/bin/commands/update/release-keys/
# holds key sets derived from seeds committed in crates/release-sign/src/main.rs,
# so anyone could sign a release those binaries accept. Dev builds trusting them
# is harmless; SHIPPING a binary that trusts them would hand every node's update
# path to anyone who reads the source. This script is the release-side guard,
# run by release.yml's preflight and again by cross-compile.yml before signing.
#
# Two independent checks, so deleting the marker file alone does not pass:
#   1. the PLACEHOLDER-KEYS-DO-NOT-RELEASE marker must not exist;
#   2. neither committed key set may hash to a known placeholder digest.
#
# Usage: scripts/check-release-keys.sh [repo-root]   (default: this checkout)
set -euo pipefail

ROOT="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
KEYS="$ROOT/crates/core/src/bin/commands/update/release-keys"

# sha256 of the placeholder key sets: seeds [0x52; 32] (release) and
# [0x56; 32] (recovery), Ed25519 and ML-DSA-87 both derived from the seed
# (`freenet-release-sign keyset --placeholder <role> --derive-ed25519`).
# release_keys.rs `placeholder_digests_in_the_release_check_match_the_seeds`
# derives them from the SEEDS, not from the committed files, so they stay
# checked after the real key sets replace the placeholders.
PLACEHOLDER_RELEASE_SHA256=6e955042e1c0a12cd93aeea343d56aeab2726c1da5d583235e3a966d40616fd4
PLACEHOLDER_RECOVERY_SHA256=36207c3d919877908a0fb190581cf01b497bb0e0cff50da99aaf6c4629758c9e

fail=0
if [ -e "$KEYS/PLACEHOLDER-KEYS-DO-NOT-RELEASE" ]; then
  echo "::error::$KEYS/PLACEHOLDER-KEYS-DO-NOT-RELEASE exists: the release/recovery key sets are public placeholders. Commit the real key sets (docs/RELEASING.md, 'Hybrid release signing') before releasing."
  fail=1
fi
for role in release recovery; do
  file="$KEYS/$role-keyset.bin"
  if [ ! -s "$file" ]; then
    echo "::error::$file is missing or empty."
    fail=1
    continue
  fi
  digest="$(sha256sum "$file" | cut -d' ' -f1)"
  case "$digest" in
    "$PLACEHOLDER_RELEASE_SHA256"|"$PLACEHOLDER_RECOVERY_SHA256")
      echo "::error::$file is a PUBLIC placeholder key set (sha256 $digest); anyone can sign for it."
      fail=1
      ;;
  esac
done
if [ "$(sha256sum "$KEYS/release-keyset.bin" 2>/dev/null | cut -d' ' -f1)" = \
     "$(sha256sum "$KEYS/recovery-keyset.bin" 2>/dev/null | cut -d' ' -f1)" ]; then
  echo "::error::the release and recovery key sets are identical; the recovery set must come from a separate seed."
  fail=1
fi
if [ "$fail" -ne 0 ]; then
  exit 1
fi
echo "OK: release and recovery key sets are not placeholders."
