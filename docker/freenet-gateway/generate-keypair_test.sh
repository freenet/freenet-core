#!/usr/bin/env bash
# Regression tests for docker/freenet-gateway/generate-keypair.sh and its
# startup-time wiring in Dockerfile / freenet-gateway-startup.sh.
#
# Run manually: bash docker/freenet-gateway/generate-keypair_test.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GEN="$SCRIPT_DIR/generate-keypair.sh"
DOCKERFILE="$SCRIPT_DIR/Dockerfile"
STARTUP="$SCRIPT_DIR/freenet-gateway-startup.sh"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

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

# 1. Generates a valid 64-lowercase-hex-char X25519 secret key with 0700 dir
#    and 0600 file permissions when KEYPAIR_FILE points to a nested directory.
KEY="$WORK/nested/keys/transport-keypair.pem"
KEYPAIR_FILE="$KEY" bash "$GEN" > /dev/null
key_content="$(tr -d '\r\n' < "$KEY")"
check "generates a 64-char lowercase hex key" \
    "$([[ "$key_content" =~ ^[0-9a-f]{64}$ ]] && echo yes || echo no)" "yes"
check "keypair file mode is 600" "$(stat -c '%a' "$KEY")" "600"
check "keypair parent dir mode is 700" "$(stat -c '%a' "$(dirname "$KEY")")" "700"

# 2. Existing keypair is left untouched on re-run (idempotency).
KEYPAIR_FILE="$KEY" bash "$GEN" > /dev/null
check "re-run preserves existing keypair byte-for-byte" \
    "$(tr -d '\r\n' < "$KEY")" "$key_content"

# 3. Failed openssl exits non-zero and leaves neither a 0-byte keypair nor a
#    leftover temp file.
STUB_FAIL="$WORK/bin-fail"
mkdir -p "$STUB_FAIL"
cat > "$STUB_FAIL/openssl" <<'EOF'
#!/usr/bin/env bash
exit 1
EOF
chmod +x "$STUB_FAIL/openssl"
FAIL_DIR="$WORK/fail-case"
FAIL_KEY="$FAIL_DIR/transport-keypair.pem"
rc=0
PATH="$STUB_FAIL:$PATH" KEYPAIR_FILE="$FAIL_KEY" bash "$GEN" > /dev/null 2>&1 || rc=$?
check "failing openssl returns non-zero" "$([[ "$rc" -ne 0 ]] && echo yes || echo no)" "yes"
check "failing openssl leaves no 0-byte keypair file" \
    "$([[ ! -e "$FAIL_KEY" ]] && echo yes || echo no)" "yes"
leftover_count="$(find "$FAIL_DIR" -maxdepth 1 -name '.transport-keypair.*' | wc -l | tr -d ' ')"
check "failing openssl cleans up temporary files" "$leftover_count" "0"

# 4. Short/corrupt openssl output is rejected atomically.
STUB_SHORT="$WORK/bin-short"
mkdir -p "$STUB_SHORT"
cat > "$STUB_SHORT/openssl" <<'EOF'
#!/usr/bin/env bash
echo "deadbeef"
EOF
chmod +x "$STUB_SHORT/openssl"
SHORT_DIR="$WORK/short-case"
SHORT_KEY="$SHORT_DIR/transport-keypair.pem"
rc=0
PATH="$STUB_SHORT:$PATH" KEYPAIR_FILE="$SHORT_KEY" bash "$GEN" > /dev/null 2>&1 || rc=$?
check "short openssl output is rejected" "$([[ "$rc" -ne 0 ]] && echo yes || echo no)" "yes"
check "short openssl output leaves no partial keypair file" \
    "$([[ ! -e "$SHORT_KEY" ]] && echo yes || echo no)" "yes"

# 5. Dockerfile does not bake a keypair at build time; startup script runs it.
check "Dockerfile does not invoke generate-keypair.sh during image build" \
    "$(grep -cE '^[[:space:]]*RUN[[:space:]]+(/usr/local/bin/)?generate-keypair\.sh' "$DOCKERFILE" || true)" "0"
# shellcheck disable=SC2016  # literal match for $TRANSPORT_KEYPAIR in startup script
check "freenet-gateway-startup.sh invokes generate-keypair.sh at startup" \
    "$(grep -cE 'KEYPAIR_FILE="\$TRANSPORT_KEYPAIR"[[:space:]]+/usr/local/bin/generate-keypair\.sh' "$STARTUP" || true)" "1"

if [[ "$FAILURES" -ne 0 ]]; then
    echo "$FAILURES failure(s)" >&2
    exit 1
fi
echo "All generate-keypair.sh tests passed."
