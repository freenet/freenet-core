#!/bin/bash
set -euo pipefail

export RUST_BACKTRACE="${RUST_BACKTRACE:-1}"
export RUST_LOG="${RUST_LOG:-info}"

CONFIG_DIR="${FREENET_CONFIG_DIR:-/data/config}"
DATA_DIR="${FREENET_DATA_DIR:-/data/node}"
LOG_DIR="${LOG_DIR:-/data/logs}"
export LOG_DIR
HOME="${FREENET_HOME_DIR:-${HOME:-/data/home}}"
export HOME

TRANSPORT_KEYPAIR="${TRANSPORT_KEYPAIR:-}"
PUBLIC_NETWORK_ADDRESS="${PUBLIC_NETWORK_ADDRESS:-}"
NETWORK_PORT="${NETWORK_PORT:-31337}"
PUBLIC_NETWORK_PORT="${PUBLIC_NETWORK_PORT:-$NETWORK_PORT}"
FREENET_BIN="${FREENET_BIN:-freenet}"

# Check if required environment variables are set
if [ -z "$TRANSPORT_KEYPAIR" ] || [ -z "$PUBLIC_NETWORK_ADDRESS" ]; then
    echo "Error: TRANSPORT_KEYPAIR and PUBLIC_NETWORK_ADDRESS must be set (PUBLIC_NETWORK_ADDRESS must be an IP address)." >&2
    exit 1
fi

# Ensure writable state directories exist on the data volume.
for dir in "$CONFIG_DIR" "$DATA_DIR" "$LOG_DIR" "$HOME"; do
    if ! mkdir -p "$dir" 2>/dev/null || [ ! -w "$dir" ]; then
        echo "Error: cannot create or write to ${dir} as uid $(id -u)." >&2
        echo "Ensure the mounted volume is owned by or writable by uid $(id -u) (default: 1000)." >&2
        exit 1
    fi
done

# Generate a per-container X25519 transport keypair if one does not exist yet.
# FREENET_GENERATE_KEYPAIR_BIN is an optional test override for unprivileged host tests.
if [ -n "${FREENET_GENERATE_KEYPAIR_BIN:-}" ]; then
    KEYPAIR_FILE="$TRANSPORT_KEYPAIR" "$FREENET_GENERATE_KEYPAIR_BIN"
else
    KEYPAIR_FILE="$TRANSPORT_KEYPAIR" /usr/local/bin/generate-keypair.sh
fi

echo "Starting Freenet Gateway with the following parameters:"
echo "  User: $(id -un 2>/dev/null || id -u) (uid=$(id -u), gid=$(id -g))"
echo "  Config Dir: $CONFIG_DIR"
echo "  Data Dir: $DATA_DIR"
echo "  Log Dir: $LOG_DIR"
echo "  Transport Keypair: $TRANSPORT_KEYPAIR"
echo "  Public Network Address: $PUBLIC_NETWORK_ADDRESS"
echo "  Public Network Port: $PUBLIC_NETWORK_PORT"
echo "  Network Port: $NETWORK_PORT"

# Pass --disable-auto-update because the container binary at /usr/local/bin/freenet
# is immutable and runs without an update supervisor; without this flag, a newer
# GitHub release would trigger exit code 42 in a loop. Upgrade by rebuilding or
# pulling a newer image with FREENET_VERSION.
exec "$FREENET_BIN" network \
    --id "test-gateway-${HOSTNAME:-gateway}" \
    --skip-load-from-network \
    --is-gateway \
    --disable-auto-update \
    --config-dir "$CONFIG_DIR" \
    --data-dir "$DATA_DIR" \
    --transport-keypair "$TRANSPORT_KEYPAIR" \
    --network-port "$NETWORK_PORT" \
    --public-network-address "$PUBLIC_NETWORK_ADDRESS" \
    --public-network-port "$PUBLIC_NETWORK_PORT" \
    "$@"
