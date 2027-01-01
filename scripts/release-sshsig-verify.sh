#!/usr/bin/env bash
# Verify SHA256SUMS.txt.sshsig, the OpenSSH signature that release-sshsig-sign.sh
# makes, against the committed release public key.
#
# scripts/install.sh itself no longer uses this signature: it requires
# SHA256SUMS.txt.sigset. Releases still carry it for copies of install.sh from
# 1.0.3 and older, which check it where OpenSSL >= 3.0 is missing.
#
# Usage: scripts/release-sshsig-verify.sh <manifest> <sshsig>
# Needs: ssh-keygen (>= 8.1), base64.
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <manifest> <sshsig>" >&2
  exit 2
fi
key_der="$(dirname "${BASH_SOURCE[0]}")/../docker/freenet-node/release-signing-key.der"

signers="$(mktemp)"
trap 'rm -f "$signers"' EXIT
# An OpenSSH Ed25519 public key is its type and the raw 32-byte key, each after
# its length. The raw key is the end of the DER file.
blob="$({ printf '\0\0\0\013ssh-ed25519\0\0\0\040'; tail -c 32 "$key_der"; } | base64 | tr -d '\n')"
printf 'freenet-release namespaces="freenet-release" ssh-ed25519 %s\n' "$blob" > "$signers"
if ! ssh-keygen -Y verify -f "$signers" -I freenet-release -n freenet-release -s "$2" < "$1"; then
  echo "::error::$2 is not a good signature of $1 by the release key" >&2
  exit 1
fi
