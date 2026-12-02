#!/usr/bin/env bash
# Regression tests for docker/freenet-gateway/ Dockerfile, release-signing key
# parity, docker-compose.yml, and freenet-gateway-startup.sh.
#
# Run manually: bash docker/freenet-gateway/gateway-docker_test.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
DOCKERFILE="$SCRIPT_DIR/Dockerfile"
COMPOSE="$SCRIPT_DIR/docker-compose.yml"
STARTUP="$SCRIPT_DIR/freenet-gateway-startup.sh"
KEYGEN="$SCRIPT_DIR/generate-keypair.sh"
GW_KEY="$SCRIPT_DIR/release-signing-key.der"
NODE_KEY="$REPO_ROOT/docker/freenet-node/release-signing-key.der"

WORK="$(mktemp -d)"
cleanup() {
    chmod -R u+w "$WORK" 2>/dev/null || true
    rm -rf "$WORK"
}
trap cleanup EXIT

FAILURES=0
check() {
    local desc="$1" actual="$2" expected="$3"
    if [[ "$actual" == "$expected" ]]; then
        echo "ok   - $desc"
    else
        echo "FAIL - $desc (got '$actual', expected '$expected')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

# Asserts that ARGS_LOG contains adjacent lines "<flag>" followed by "<value>".
has_flag_pair() {
    local file="$1" flag="$2" val="$3"
    awk -v f="$flag" -v v="$val" '
        prev == f && $0 == v { found = 1; exit }
        { prev = $0 }
        END { print (found ? "yes" : "no") }
    ' "$file"
}

# Strip comment lines from the Dockerfile so prose comments cannot satisfy or
# defeat structural checks.
DOCKERFILE_CODE="$(grep -vE '^[[:space:]]*#' "$DOCKERFILE")"

# 1. Base image and supply-chain verification invariants
check "Dockerfile does not use a node: base image" \
    "$(grep -ciE '^[[:space:]]*FROM[[:space:]].*node:' <<< "$DOCKERFILE_CODE" || true)" "0"

# shellcheck disable=SC2016  # literal match for $BUILDPLATFORM in Dockerfile
check "Dockerfile uses debian *-slim in both fetch and runtime stages" \
    "$(grep -cE '^[[:space:]]*FROM[[:space:]]+(--platform=\$BUILDPLATFORM[[:space:]]+)?debian:[a-z0-9.-]+-slim(@sha256:[0-9a-f]+)?([[:space:]]+AS[[:space:]]+fetch)?[[:space:]]*$' <<< "$DOCKERFILE_CODE" || true)" "2"

check "Dockerfile does not install rustup" \
    "$(grep -ciE 'rustup' <<< "$DOCKERFILE_CODE" || true)" "0"

check "Dockerfile does not run git clone" \
    "$(grep -ciE 'git[[:space:]]+clone' <<< "$DOCKERFILE_CODE" || true)" "0"

check "Dockerfile does not run cargo install" \
    "$(grep -ciE 'cargo[[:space:]]+install' <<< "$DOCKERFILE_CODE" || true)" "0"

check "Dockerfile declares ARG FREENET_VERSION" \
    "$(grep -cE '^[[:space:]]*ARG[[:space:]]+FREENET_VERSION=' <<< "$DOCKERFILE_CODE" || true)" "1"

check "Dockerfile copies release-signing-key.der into /etc/freenet/" \
    "$(grep -cE '^[[:space:]]*COPY[[:space:]]+release-signing-key\.der[[:space:]]+/etc/freenet/release-signing-key\.der[[:space:]]*$' <<< "$DOCKERFILE_CODE" || true)" "1"

check "Dockerfile verifies SHA256SUMS.txt.sig with openssl pkeyutl" \
    "$(grep -cF 'openssl pkeyutl -verify -pubin -keyform DER' <<< "$DOCKERFILE_CODE" || true)" "1"

check "Dockerfile verifies SHA256SUMS.txt checksum with sha256sum -c" \
    "$(grep -cF 'sha256sum -c asset.sha256' <<< "$DOCKERFILE_CODE" || true)" "1"

check "Dockerfile fails closed on non-200 signature fetch (no absent fallback)" \
    "$(grep -cF 'echo absent > /tmp/signature-status' <<< "$DOCKERFILE_CODE" || true)" "0"

check "Dockerfile refuses to build an unverified image" \
    "$(grep -cF 'refusing to build an unverified image' <<< "$DOCKERFILE_CODE" || true)" "1"

check "Dockerfile copies verified signature-status marker to runtime stage" \
    "$(grep -cE '^[[:space:]]*COPY[[:space:]]+--from=fetch[[:space:]]+/tmp/signature-status[[:space:]]+/etc/freenet/signature-status[[:space:]]*$' <<< "$DOCKERFILE_CODE" || true)" "1"

# Verify signature check occurs strictly before sha256sum -c and tarball extraction
# using comment-stripped code so prose comments cannot satisfy the ordering check.
sig_line="$(grep -nF 'openssl pkeyutl -verify' <<< "$DOCKERFILE_CODE" | head -n 1 | cut -d: -f1 || true)"
sha_line="$(grep -nF 'sha256sum -c asset.sha256' <<< "$DOCKERFILE_CODE" | head -n 1 | cut -d: -f1 || true)"
# shellcheck disable=SC2016  # literal match for ${asset} in Dockerfile
tar_line="$(grep -nF 'tar xzf "${asset}"' <<< "$DOCKERFILE_CODE" | head -n 1 | cut -d: -f1 || true)"
order_ok="no"
if [[ -n "$sig_line" && -n "$sha_line" && -n "$tar_line" ]] \
    && (( sig_line < sha_line && sha_line < tar_line )); then
    order_ok="yes"
fi
check "Dockerfile verifies signature before sha256sum before tar extract" "$order_ok" "yes"

check "Dockerfile extracts tarball into isolated /tmp/extract with --no-same-owner --no-same-permissions" \
    "$(grep -cF -- '-C /tmp/extract --no-same-owner --no-same-permissions' <<< "$DOCKERFILE_CODE" || true)" "1"

check "Dockerfile rejects symlinked extracted binary" \
    "$(grep -cF 'test ! -L /tmp/extract/freenet' <<< "$DOCKERFILE_CODE" || true)" "1"

chown_line="$(grep -nF 'chown -R freenet:freenet /data' <<< "$DOCKERFILE_CODE" | head -n 1 | cut -d: -f1 || true)"
vol_line="$(grep -nE '^[[:space:]]*VOLUME[[:space:]]+\["/data"\][[:space:]]*$' <<< "$DOCKERFILE_CODE" | head -n 1 | cut -d: -f1 || true)"
vol_order_ok="no"
if [[ -n "$chown_line" && -n "$vol_line" ]] && (( chown_line < vol_line )); then
    vol_order_ok="yes"
fi
check "Dockerfile chowns /data before VOLUME [\"/data\"]" "$vol_order_ok" "yes"

# 2. Non-root runtime, logging, port, and keygen invariants
last_user="$(grep -E '^[[:space:]]*USER[[:space:]]+' <<< "$DOCKERFILE_CODE" | tail -n 1 | awk '{print $2}' || true)"
check "Dockerfile final USER directive is non-root 1000:1000" "$last_user" "1000:1000"

check "Dockerfile creates freenet user with uid 1000" \
    "$(grep -cE 'useradd[[:space:]]+--uid[[:space:]]+1000[[:space:]]+--gid[[:space:]]+freenet' <<< "$DOCKERFILE_CODE" || true)" "1"

# Collapse line continuations, strip only plain chmod invocations with literal path
# tokens (no $, backticks, quotes, or parens), and assert no RUN instruction still
# mentions generate-keypair.sh (catching shell-form, exec-form, subshells, and chains).
DOCKERFILE_JOINED="$(awk '/\\$/ { sub(/\\$/, ""); printf "%s", $0; next } { print }' <<< "$DOCKERFILE_CODE")"
DOCKERFILE_NO_PLAIN_CHMOD="$(sed -E 's/chmod[[:space:]]+[0-7a-zA-Z+,=-]+([[:space:]]+[a-zA-Z0-9_./-]+)+//g' <<< "$DOCKERFILE_JOINED")"
check "Dockerfile does not execute generate-keypair.sh in any RUN instruction" \
    "$(grep -cE '^[[:space:]]*RUN[[:space:]].*generate-keypair\.sh' <<< "$DOCKERFILE_NO_PLAIN_CHMOD" || true)" "0"

check "Dockerfile sets FREENET_LOG_TO_CONSOLE=1" \
    "$(grep -cF 'FREENET_LOG_TO_CONSOLE=1' <<< "$DOCKERFILE_CODE" || true)" "1"

check "Dockerfile does not hardcode PUBLIC_NETWORK_PORT in ENV" \
    "$(grep -cE 'PUBLIC_NETWORK_PORT=' <<< "$DOCKERFILE_CODE" || true)" "0"

check "Dockerfile exposes 31337/udp" \
    "$(grep -cE '^[[:space:]]*EXPOSE[[:space:]]+31337/udp[[:space:]]*$' <<< "$DOCKERFILE_CODE" || true)" "1"

check "Dockerfile does not reference /root/" \
    "$(grep -cF '/root/' <<< "$DOCKERFILE_CODE" || true)" "0"

check "generate-keypair.sh does not default to /root/" \
    "$(grep -cF '/root/' "$KEYGEN" || true)" "0"

# 3. Release signing key parity with docker/freenet-node/release-signing-key.der
check "gateway release-signing-key.der exists as a regular file (not symlink)" \
    "$([[ -f "$GW_KEY" && ! -L "$GW_KEY" ]] && echo yes || echo no)" "yes"

if [[ -f "$GW_KEY" && -f "$NODE_KEY" ]]; then
    check "gateway release-signing-key.der is 44 bytes (Ed25519 SPKI DER)" \
        "$(wc -c < "$GW_KEY" | tr -d ' ')" "44"
    check "gateway release-signing-key.der matches docker/freenet-node/release-signing-key.der" \
        "$(cmp -s "$GW_KEY" "$NODE_KEY" && echo yes || echo no)" "yes"
    check "gateway release-signing-key.der is a valid DER public key for openssl" \
        "$(openssl pkey -pubin -inform DER -in "$GW_KEY" -noout >/dev/null 2>&1 && echo yes || echo no)" "yes"
else
    check "gateway and node release-signing-key.der both exist" "no" "yes"
fi

# 4. docker-compose.yml non-root and valid IP invariants
COMPOSE_CODE="$(grep -vE '^[[:space:]]*#' "$COMPOSE")"
check "docker-compose.yml does not reference /root/" \
    "$(grep -cF '/root/' <<< "$COMPOSE_CODE" || true)" "0"

check "docker-compose.yml mounts persistent volume at /data" \
    "$(grep -cE 'freenet-gateway-data:/data[[:space:]]*$' <<< "$COMPOSE_CODE" || true)" "1"

check "docker-compose.yml sets TRANSPORT_KEYPAIR under /data/" \
    "$(grep -cE 'TRANSPORT_KEYPAIR:[[:space:]]*/data/' <<< "$COMPOSE_CODE" || true)" "1"

check "docker-compose.yml default PUBLIC_NETWORK_ADDRESS is an IPv4 address (not a hostname)" \
    "$(grep -cE 'PUBLIC_NETWORK_ADDRESS:[[:space:]]*(\$\{PUBLIC_NETWORK_ADDRESS:-)?[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+\}?[[:space:]]*$' <<< "$COMPOSE_CODE" || true)" "1"

# shellcheck disable=SC2016  # literal match for compose variable fallback
check "docker-compose.yml defaults PUBLIC_NETWORK_PORT from NETWORK_PORT" \
    "$(grep -cF 'PUBLIC_NETWORK_PORT: ${PUBLIC_NETWORK_PORT:-${NETWORK_PORT:-31337}}' <<< "$COMPOSE_CODE" || true)" "1"

# 5. freenet-gateway-startup.sh runtime tests against a fake freenet binary
FAKE_BIN="$WORK/bin"
mkdir -p "$FAKE_BIN"
ARGS_LOG="$WORK/freenet-args.log"
ENV_LOG="$WORK/freenet-env.log"
cat > "$FAKE_BIN/freenet" <<EOF
#!/usr/bin/env bash
printf '%s\n' "\$@" > "$ARGS_LOG"
printf 'RUST_LOG=%s\nRUST_BACKTRACE=%s\nLOG_DIR=%s\nHOME=%s\n' \
    "\${RUST_LOG:-}" "\${RUST_BACKTRACE:-}" "\${LOG_DIR:-}" "\${HOME:-}" > "$ENV_LOG"
EOF
chmod +x "$FAKE_BIN/freenet"

# 5a. Fails fast when PUBLIC_NETWORK_ADDRESS is missing
rc=0
env -i PATH="$FAKE_BIN:$PATH" \
    TRANSPORT_KEYPAIR="$WORK/missing-addr/keys/transport-keypair.pem" \
    FREENET_CONFIG_DIR="$WORK/missing-addr/config" \
    FREENET_DATA_DIR="$WORK/missing-addr/node" \
    LOG_DIR="$WORK/missing-addr/logs" \
    FREENET_HOME_DIR="$WORK/missing-addr/home" \
    FREENET_GENERATE_KEYPAIR_BIN="$KEYGEN" \
    bash "$STARTUP" >/dev/null 2>&1 || rc=$?
check "startup exits non-zero when PUBLIC_NETWORK_ADDRESS is unset" \
    "$([[ "$rc" -ne 0 ]] && echo yes || echo no)" "yes"

# 5b. Fails fast when TRANSPORT_KEYPAIR is missing
rc=0
env -i PATH="$FAKE_BIN:$PATH" \
    PUBLIC_NETWORK_ADDRESS="198.51.100.10" \
    FREENET_CONFIG_DIR="$WORK/missing-key/config" \
    FREENET_DATA_DIR="$WORK/missing-key/node" \
    LOG_DIR="$WORK/missing-key/logs" \
    FREENET_HOME_DIR="$WORK/missing-key/home" \
    FREENET_GENERATE_KEYPAIR_BIN="$KEYGEN" \
    bash "$STARTUP" >/dev/null 2>&1 || rc=$?
check "startup exits non-zero when TRANSPORT_KEYPAIR is unset" \
    "$([[ "$rc" -ne 0 ]] && echo yes || echo no)" "yes"

# 5c. Fails fast on unwritable state directory (non-root only)
if [[ "$(id -u)" -ne 0 ]]; then
    RO_DIR="$WORK/readonly"
    mkdir -p "$RO_DIR"
    chmod 500 "$RO_DIR"
    rc=0
    env -i PATH="$FAKE_BIN:$PATH" \
        PUBLIC_NETWORK_ADDRESS="198.51.100.10" \
        TRANSPORT_KEYPAIR="$RO_DIR/keys/transport-keypair.pem" \
        FREENET_CONFIG_DIR="$RO_DIR/config" \
        FREENET_DATA_DIR="$RO_DIR/node" \
        LOG_DIR="$RO_DIR/logs" \
        FREENET_HOME_DIR="$RO_DIR/home" \
        FREENET_GENERATE_KEYPAIR_BIN="$KEYGEN" \
        bash "$STARTUP" >/dev/null 2>&1 || rc=$?
    chmod 700 "$RO_DIR"
    check "startup exits non-zero when state directory is unwritable" \
        "$([[ "$rc" -ne 0 ]] && echo yes || echo no)" "yes"
fi

# 5d. Happy path: generates keypair, passes all gateway flags as pairs, preserves caller env overrides
RUN_DIR="$WORK/run-ok"
KEY_PATH="$RUN_DIR/keys/transport-keypair.pem"
env -i PATH="$FAKE_BIN:$PATH" \
    HOSTNAME="gw-test-1" \
    PUBLIC_NETWORK_ADDRESS="198.51.100.42" \
    PUBLIC_NETWORK_PORT="31338" \
    NETWORK_PORT="31337" \
    TRANSPORT_KEYPAIR="$KEY_PATH" \
    FREENET_CONFIG_DIR="$RUN_DIR/config" \
    FREENET_DATA_DIR="$RUN_DIR/node" \
    LOG_DIR="$RUN_DIR/logs" \
    FREENET_HOME_DIR="$RUN_DIR/home" \
    RUST_LOG="warn" \
    RUST_BACKTRACE="0" \
    FREENET_GENERATE_KEYPAIR_BIN="$KEYGEN" \
    bash "$STARTUP" --extra-flag >/dev/null

key_val="$(tr -d '\r\n' < "$KEY_PATH")"
check "startup generates 64-char hex X25519 keypair" \
    "$([[ "$key_val" =~ ^[0-9a-f]{64}$ ]] && echo yes || echo no)" "yes"
check "startup creates keypair file mode 600" "$(stat -c '%a' "$KEY_PATH")" "600"
check "startup creates keypair dir mode 700" "$(stat -c '%a' "$(dirname "$KEY_PATH")")" "700"
check "startup passes network subcommand" "$(sed -n '1p' "$ARGS_LOG")" "network"
check "startup passes --id test-gateway-gw-test-1" "$(has_flag_pair "$ARGS_LOG" '--id' 'test-gateway-gw-test-1')" "yes"
check "startup passes --is-gateway" "$(grep -cxF -- '--is-gateway' "$ARGS_LOG" || true)" "1"
check "startup passes --skip-load-from-network" "$(grep -cxF -- '--skip-load-from-network' "$ARGS_LOG" || true)" "1"
check "startup passes --disable-auto-update" "$(grep -cxF -- '--disable-auto-update' "$ARGS_LOG" || true)" "1"
check "startup passes --config-dir pair" "$(has_flag_pair "$ARGS_LOG" '--config-dir' "$RUN_DIR/config")" "yes"
check "startup passes --data-dir pair" "$(has_flag_pair "$ARGS_LOG" '--data-dir' "$RUN_DIR/node")" "yes"
check "startup passes --transport-keypair pair" "$(has_flag_pair "$ARGS_LOG" '--transport-keypair' "$KEY_PATH")" "yes"
check "startup passes --public-network-address pair" "$(has_flag_pair "$ARGS_LOG" '--public-network-address' '198.51.100.42')" "yes"
check "startup passes --public-network-port pair" "$(has_flag_pair "$ARGS_LOG" '--public-network-port' '31338')" "yes"
check "startup passes --network-port pair" "$(has_flag_pair "$ARGS_LOG" '--network-port' '31337')" "yes"
check "startup forwards extra arguments" "$(grep -cxF -- '--extra-flag' "$ARGS_LOG" || true)" "1"
check "startup preserves caller RUST_LOG override" "$(grep -cxF 'RUST_LOG=warn' "$ENV_LOG" || true)" "1"
check "startup preserves caller RUST_BACKTRACE override" "$(grep -cxF 'RUST_BACKTRACE=0' "$ENV_LOG" || true)" "1"
check "startup exports LOG_DIR to freenet" "$(grep -cxF "LOG_DIR=$RUN_DIR/logs" "$ENV_LOG" || true)" "1"
check "startup exports HOME to freenet" "$(grep -cxF "HOME=$RUN_DIR/home" "$ENV_LOG" || true)" "1"

# 5e. Re-run preserves existing keypair byte-for-byte and defaults PUBLIC_NETWORK_PORT from NETWORK_PORT
env -i PATH="$FAKE_BIN:$PATH" \
    HOSTNAME="gw-test-1" \
    PUBLIC_NETWORK_ADDRESS="198.51.100.42" \
    NETWORK_PORT="31338" \
    TRANSPORT_KEYPAIR="$KEY_PATH" \
    FREENET_CONFIG_DIR="$RUN_DIR/config" \
    FREENET_DATA_DIR="$RUN_DIR/node" \
    LOG_DIR="$RUN_DIR/logs" \
    FREENET_HOME_DIR="$RUN_DIR/home" \
    FREENET_GENERATE_KEYPAIR_BIN="$KEYGEN" \
    bash "$STARTUP" >/dev/null
check "startup re-run preserves existing keypair byte-for-byte" \
    "$(tr -d '\r\n' < "$KEY_PATH")" "$key_val"
check "startup defaults PUBLIC_NETWORK_PORT from NETWORK_PORT when unset" \
    "$(has_flag_pair "$ARGS_LOG" '--public-network-port' '31338')" "yes"
check "startup passes overridden NETWORK_PORT" \
    "$(has_flag_pair "$ARGS_LOG" '--network-port' '31338')" "yes"

if [[ "$FAILURES" -ne 0 ]]; then
    echo "$FAILURES failure(s)" >&2
    exit 1
fi
echo "All freenet-gateway Docker tests passed."
