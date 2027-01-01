#!/usr/bin/env bash
# Produce SHA256SUMS.txt.sshsig: an OpenSSH SSHSIG signature (namespace
# "freenet-release") over the release manifest, made with the SAME Ed25519
# release key that produces the raw SHA256SUMS.txt.sig.
#
# Why: copies of scripts/install.sh from 1.0.3 and older verify the raw .sig with
# `openssl pkeyutl -rawin`, which needs OpenSSL >= 3.0. Where that is missing (stock
# macOS, OpenSSL 1.1.1 distributions) they check this signature with `ssh-keygen -Y
# verify`. Later copies need neither: they require SHA256SUMS.txt.sigset.
#
# The release secret FREENET_RELEASE_SIGNING_KEY is a PKCS#8 PEM Ed25519 key,
# which ssh-keygen cannot load. This script converts it to an unencrypted
# OpenSSH private key in a 0700 temp directory, signs, removes the temp key,
# and verifies the result against the EXPECTED public key, so a signature made
# with the wrong key never leaves this step.
#
# Usage: scripts/release-sshsig-sign.sh <pkcs8-pem-key> <manifest> <out> <expected-pubkey-hex>
# Needs: openssl (>= 1.1.1, for Ed25519 PEM parsing), ssh-keygen (>= 8.1),
# python3, od, base64.
set -euo pipefail
# Never trace this script: it handles the release signing key, and `set -x`
# would echo the key material and the seed into the CI log. Do not remove.
set +x

NAMESPACE="freenet-release"
PRINCIPAL="freenet-release"

if [ "$#" -ne 4 ]; then
  echo "usage: $0 <pkcs8-pem-key> <manifest> <out> <expected-pubkey-hex>" >&2
  exit 2
fi
key_pem=$1
manifest=$2
out=$3
expected_hex=$4

case "$expected_hex" in
  *[!0123456789abcdef]*) echo "::error::expected public key is not lowercase hex" >&2; exit 1 ;;
esac
if [ "${#expected_hex}" -ne 64 ]; then
  echo "::error::expected public key must be 64 hex chars" >&2
  exit 1
fi
if [ ! -s "$manifest" ]; then
  echo "::error::$manifest is missing or empty; refusing to sign." >&2
  exit 1
fi

work="$(mktemp -d)"
chmod 700 "$work"
cleanup() {
  if [ -f "$work/id" ]; then shred -u "$work/id" 2>/dev/null || rm -f "$work/id"; fi
  rm -rf "$work"
}
trap cleanup EXIT

# PKCS#8 Ed25519 private key DER: a fixed 16-byte prefix, then the 32-byte seed.
priv_hex="$(openssl pkey -in "$key_pem" -outform DER | od -An -v -tx1 | tr -d ' \n')"
case "$priv_hex" in
  302e020100300506032b657004220420*) ;;
  *) echo "::error::signing key is not a PKCS#8 Ed25519 private key" >&2; exit 1 ;;
esac
if [ "${#priv_hex}" -ne 96 ]; then
  echo "::error::unexpected PKCS#8 Ed25519 key length" >&2
  exit 1
fi
pub_hex="$(openssl pkey -in "$key_pem" -pubout -outform DER | tail -c 32 | od -An -v -tx1 | tr -d ' \n')"
if [ "$pub_hex" != "$expected_hex" ]; then
  echo "::error::signing key does not match the expected release public key" >&2
  exit 1
fi

# Build the openssh-key-v1 container. Key material goes through stdin, never
# argv, so it is not visible in the process list.
umask 077
printf '%s %s\n' "${priv_hex:32}" "$pub_hex" | python3 -I -c '
import base64, os, struct, sys
seed_hex, pub_hex = sys.stdin.read().split()
seed, pub = bytes.fromhex(seed_hex), bytes.fromhex(pub_hex)
def s(b): return struct.pack(">I", len(b)) + b
pubblob = s(b"ssh-ed25519") + s(pub)
check = os.urandom(4)
priv = check + check + s(b"ssh-ed25519") + s(pub) + s(seed + pub) + s(b"freenet-release")
i = 1
while len(priv) % 8:
    priv += bytes([i]); i += 1
blob = b"openssh-key-v1\0" + s(b"none") + s(b"none") + s(b"") + struct.pack(">I", 1) + s(pubblob) + s(priv)
b64 = base64.b64encode(blob).decode()
lines = [b64[j:j + 70] for j in range(0, len(b64), 70)]
fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, "w") as f:
    f.write("-----BEGIN OPENSSH PRIVATE KEY-----\n" + "\n".join(lines) + "\n-----END OPENSSH PRIVATE KEY-----\n")
' "$work/id"

# The public form of the EXPECTED key, independent of the converted file.
expected_ssh_pub="$(printf '%s' "$expected_hex" | python3 -I -c '
import base64, struct, sys
k = bytes.fromhex(sys.stdin.read().strip())
def s(b): return struct.pack(">I", len(b)) + b
print("ssh-ed25519 " + base64.b64encode(s(b"ssh-ed25519") + s(k)).decode())
')"
derived_ssh_pub="$(ssh-keygen -y -f "$work/id" | awk '{print $1" "$2}')"
if [ "$derived_ssh_pub" != "$expected_ssh_pub" ]; then
  echo "::error::converted OpenSSH key does not match the expected release public key" >&2
  exit 1
fi

# Sign stdin to stdout. Never pass the manifest as a file argument:
# `ssh-keygen -Y sign FILE` writes FILE.sig, which would overwrite the raw
# SHA256SUMS.txt.sig.
ssh-keygen -q -Y sign -f "$work/id" -n "$NAMESPACE" < "$manifest" > "$work/out.sshsig"
cleanup_key() { shred -u "$work/id" 2>/dev/null || rm -f "$work/id"; }
cleanup_key

printf '%s namespaces="%s" %s\n' "$PRINCIPAL" "$NAMESPACE" "$expected_ssh_pub" > "$work/allowed_signers"
if ! ssh-keygen -Y verify -f "$work/allowed_signers" -I "$PRINCIPAL" -n "$NAMESPACE" \
    -s "$work/out.sshsig" < "$manifest" >/dev/null; then
  echo "::error::the SSHSIG signature does not verify against the expected release key" >&2
  exit 1
fi
mv "$work/out.sshsig" "$out"
echo "Wrote $out ($(wc -c < "$out") bytes), verified against the release public key."
