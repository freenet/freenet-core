#!/usr/bin/env bash
# Tests for .github/scripts/keep_pinned_toolchain.sh, against a stub rustup.
#
# Run manually with: bash scripts/keep_pinned_toolchain_test.sh

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCRIPT="$REPO_ROOT/.github/scripts/keep_pinned_toolchain.sh"
TEST_TMP=$(mktemp -d)
trap 'rm -rf "$TEST_TMP"' EXIT

FAILURES=0
check() {
    # check <description> <actual> <expected>
    if [[ "$2" == "$3" ]]; then
        echo "ok   - $1"
    else
        echo "FAIL - $1 (got '$2', expected '$3')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

# The stub keeps its toolchains one per line in $INSTALLED. $FAIL names a
# subcommand that fails, $ACTIVE replaces the active toolchain's line, and $EOL
# is added to each line printed (a carriage return, for Windows).
mkdir "$TEST_TMP/bin"
cat > "$TEST_TMP/bin/rustup" <<'STUB'
#!/usr/bin/env bash
[[ "$1 $2" != "${FAIL:-}" ]] || exit 1
case "$1 $2" in
    "show active-toolchain")
        echo "${ACTIVE-1.100.1-x86_64-unknown-linux-gnu (overridden by '/repo/rust-toolchain.toml')}${EOL:-}" ;;
    "toolchain list")
        sed "s/^1\.100\.1-.*/& (active)/; s/^stable-.*/& (default)/; s/\$/${EOL:-}/" "$INSTALLED" ;;
    "toolchain uninstall")
        grep -qxF -- "$3" "$INSTALLED" || { echo "not installed: $3" >&2; exit 1; }
        grep -vxF -- "$3" "$INSTALLED" > "$INSTALLED.new"
        mv "$INSTALLED.new" "$INSTALLED" ;;
    *) echo "unexpected: rustup $*" >&2; exit 2 ;;
esac
STUB
chmod +x "$TEST_TMP/bin/rustup"
export INSTALLED="$TEST_TMP/installed"

run() {
    # run <toolchain>...; prints "<exit code> <warnings> <toolchains left>"
    local rc=0
    printf '%s-x86_64-unknown-linux-gnu\n' "$@" > "$INSTALLED"
    PATH="$TEST_TMP/bin:$PATH" bash "$SCRIPT" > "$TEST_TMP/out" 2>&1 || rc=$?
    echo "$rc $(grep -c '^::warning::' "$TEST_TMP/out" || true)" \
        "$(sed 's/-x86_64-unknown-linux-gnu//' "$INSTALLED" | paste -sd,)"
}

check "removes the image's stable" "$(run stable 1.100.1)" "0 0 1.100.1"
check "removes several, listed on either side" "$(run 1.100.0 1.100.1 stable)" "0 0 1.100.1"
check "nothing to remove" "$(run 1.100.1)" "0 0 1.100.1"
check "copes with Windows line endings" \
    "$(EOL=$'\r' ACTIVE=1.100.1-x86_64-unknown-linux-gnu run 1.100.0 1.100.1 stable)" "0 0 1.100.1"
# A cache miss is slow, not wrong, so it must not fail a required check.
check "warns if the active toolchain is unknown, and removes nothing" \
    "$(FAIL="show active-toolchain" run stable 1.100.1)" "0 1 stable,1.100.1"
check "warns if no toolchain is active, and removes nothing" \
    "$(ACTIVE="" run stable 1.100.1)" "0 1 stable,1.100.1"
check "warns if the active toolchain is not in the list, and removes nothing" \
    "$(ACTIVE="info: something new" run stable 1.100.1)" "0 1 stable,1.100.1"
check "warns if the toolchains cannot be listed" \
    "$(FAIL="toolchain list" run stable 1.100.1)" "0 1 stable,1.100.1"
check "warns if a toolchain cannot be removed" \
    "$(FAIL="toolchain uninstall" run stable 1.100.1)" "0 1 stable,1.100.1"

if [[ "$FAILURES" -gt 0 ]]; then
    echo "$FAILURES check(s) failed" >&2
    exit 1
fi
echo "All checks passed"
