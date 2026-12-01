#!/bin/bash
set -euo pipefail
export RUST_BACKTRACE=1
export RUST_LOG="info,freenet=debug,freenet-stdlib=debug,fdev=debug"

# Check if required environment variables are set
if [ -z "${TRANSPORT_KEYPAIR:-}" ] || [ -z "${PUBLIC_NETWORK_ADDRESS:-}" ]; then
    echo "Error: Required environment variables are not set!"
    exit 1
fi

# Generate a per-container X25519 transport keypair if one does not exist yet
KEYPAIR_FILE="$TRANSPORT_KEYPAIR" /usr/local/bin/generate-keypair.sh

echo "Starting Freenet Gateway with the following parameters:"
echo "  Transport Keypair: $TRANSPORT_KEYPAIR"
echo "  Public Network Address: $PUBLIC_NETWORK_ADDRESS"
echo "  Public Network Port: ${PUBLIC_NETWORK_PORT:-}"
echo "  Network Port: ${NETWORK_PORT:-}"

exec freenet network \
    --id "test-gateway-${HOSTNAME}" \
    --skip-load-from-network \
    --is-gateway \
    --transport-keypair "$TRANSPORT_KEYPAIR" \
    --network-port "$NETWORK_PORT" \
    --public-network-address "$PUBLIC_NETWORK_ADDRESS" \
    --public-network-port "$PUBLIC_NETWORK_PORT"
