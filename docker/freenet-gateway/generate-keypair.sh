#!/bin/bash
set -euo pipefail

KEYS_DIR="${KEYS_DIR:-/data/keys}"
KEYPAIR_FILE="${KEYPAIR_FILE:-$KEYS_DIR/transport-keypair.pem}"
KEYPAIR_DIR="$(dirname "$KEYPAIR_FILE")"

# Check for an existing keypair BEFORE creating or chmodding directories so
# pre-provisioned read-only secret mounts (e.g. :ro bind mounts or Kubernetes
# Secrets) work without requiring write permission on the parent directory.
if [ -f "$KEYPAIR_FILE" ]; then
    echo "Keypair already exists at $KEYPAIR_FILE. Skipping generation."
    exit 0
fi

if [ -e "$KEYPAIR_FILE" ]; then
    echo "Error: $KEYPAIR_FILE exists but is not a regular file." >&2
    exit 1
fi

echo "Generating new X25519 transport keypair..."
# TransportKeypair::load expects 32 raw secret key bytes encoded as 64 hex chars.
# Write to a private temp file and rename atomically so an openssl failure
# can never leave a 0-byte file that suppresses future generation.
tmp_file=""
cleanup() {
    if [ -n "$tmp_file" ] && [ -e "$tmp_file" ]; then
        rm -f "$tmp_file"
    fi
}
trap cleanup EXIT

umask 077
# Ensure the keypair directory exists with owner-only permissions
mkdir -p "$KEYPAIR_DIR"
chmod 700 "$KEYPAIR_DIR"

tmp_file="$(mktemp "$KEYPAIR_DIR/.transport-keypair.XXXXXX")"
openssl rand -hex 32 > "$tmp_file"
if [ "$(tr -d '\r\n' < "$tmp_file" | wc -c)" -ne 64 ]; then
    echo "Error: generated keypair did not contain 64 hex characters." >&2
    exit 1
fi
chmod 600 "$tmp_file"
mv -T "$tmp_file" "$KEYPAIR_FILE"
tmp_file=""
echo "Keypair generated at $KEYPAIR_FILE."
