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

# 2b. Existing keypair inside a read-only parent directory succeeds without
#     invoking mkdir or chmod (mutating either fails on :ro mounts / K8s Secrets).
RO_KEY_DIR="$WORK/ro-secret-dir"
mkdir -p "$RO_KEY_DIR"
RO_KEY="$RO_KEY_DIR/transport-keypair.pem"
cp "$KEY" "$RO_KEY"
chmod 400 "$RO_KEY"
chmod 500 "$RO_KEY_DIR"
STUB_NO_MUTATE="$WORK/bin-no-mutate"
mkdir -p "$STUB_NO_MUTATE"
for cmd in mkdir chmod; do
    cat > "$STUB_NO_MUTATE/$cmd" <<EOF
#!/usr/bin/env bash
echo "Error: $cmd must not be called when keypair already exists" >&2
exit 1
EOF
    chmod +x "$STUB_NO_MUTATE/$cmd"
done
rc=0
PATH="$STUB_NO_MUTATE:$PATH" KEYPAIR_FILE="$RO_KEY" bash "$GEN" > /dev/null 2>&1 || rc=$?
ro_dir_mode="$(stat -c '%a' "$RO_KEY_DIR")"
ro_key_mode="$(stat -c '%a' "$RO_KEY")"
chmod 700 "$RO_KEY_DIR"
check "existing keypair in read-only directory succeeds without mkdir/chmod" "$rc" "0"
check "existing keypair parent dir mode stays 500" "$ro_dir_mode" "500"
check "existing keypair file mode stays 400" "$ro_key_mode" "400"
check "existing keypair in read-only directory is preserved" \
    "$(tr -d '\r\n' < "$RO_KEY")" "$key_content"

# 2c. Non-regular path (e.g. directory from missing bind-mount file) fails fast.
DIR_AS_KEY="$WORK/dir-as-key/transport-keypair.pem"
mkdir -p "$DIR_AS_KEY"
rc=0
KEYPAIR_FILE="$DIR_AS_KEY" bash "$GEN" > /dev/null 2>&1 || rc=$?
check "directory at KEYPAIR_FILE is rejected" \
    "$([[ "$rc" -ne 0 ]] && echo yes || echo no)" "yes"
check "directory at KEYPAIR_FILE gets no hidden key written inside it" \
    "$(find "$DIR_AS_KEY" -mindepth 1 | wc -l | tr -d ' ')" "0"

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
