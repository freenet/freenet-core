#!/usr/bin/env bash
# Tests for .github/scripts/apt_update.sh, and that the workflows with apt steps
# that gate a merge or a release use it instead of a bare `apt-get update`.
#
# Run manually with: bash scripts/ci_apt_update_test.sh

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
APT_UPDATE="$REPO_ROOT/.github/scripts/apt_update.sh"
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

# The sudo stub logs the program and runs it. The apt-get stub logs its arguments
# and exits $APT_RC. One log, so it also shows the order.
mkdir "$TEST_TMP/bin"
cat > "$TEST_TMP/bin/sudo" <<'STUB'
#!/bin/sh
echo "sudo $1" >> "$CALL_LOG"
exec "$@"
STUB
cat > "$TEST_TMP/bin/apt-get" <<'STUB'
#!/bin/sh
echo "apt-get $*" >> "$CALL_LOG"
exit "${APT_RC:-0}"
STUB
chmod +x "$TEST_TMP/bin/sudo" "$TEST_TMP/bin/apt-get"
export CALL_LOG="$TEST_TMP/calls.log"
calls() { paste -sd'|' "$CALL_LOG"; }

run_update() {
    # run_update <sources dir>; prints the exit code
    local rc=0
    : > "$CALL_LOG"
    PATH="$TEST_TMP/bin:$PATH" bash "$APT_UPDATE" "$1" >/dev/null 2>&1 || rc=$?
    echo "$rc"
}

SOURCES="$TEST_TMP/sources.list.d"
mkdir "$SOURCES"
echo 'deb [arch=amd64] https://packages.microsoft.com/ubuntu/24.04/prod noble main' \
    > "$SOURCES/microsoft-prod.list"
printf 'Types: deb\nURIs: https://packages.microsoft.com/repos/azure-cli/\n' \
    > "$SOURCES/azure cli.sources"
printf 'Types: deb\nURIs: http://azure.archive.ubuntu.com/ubuntu/\n' > "$SOURCES/ubuntu.sources"

check "succeeds when Microsoft sources are listed" "$(run_update "$SOURCES")" "0"
check "removes only the Microsoft sources" "$(ls "$SOURCES")" "ubuntu.sources"
check "removes them as root before the update" "$(calls)"     "sudo rm|sudo apt-get|apt-get update"
check "succeeds when no Microsoft source is listed" "$(run_update "$SOURCES")" "0"
check "keeps the other sources" "$(ls "$SOURCES")" "ubuntu.sources"
check "succeeds when the sources directory is missing" "$(run_update "$TEST_TMP/none")" "0"
check "still updates when the directory is missing" "$(calls)"     "sudo apt-get|apt-get update"
check "reports a failed apt-get update" "$(APT_RC=100 run_update "$SOURCES")" "100"

# ci.yml holds every required check that uses apt, and cross-compile.yml builds
# the release binaries. The other two gate by hand: next-major-rehearsal.yml must
# pass before a new major version (docs/RELEASING.md), and a red
# playwright-shell.yml blocks a merge (.claude/rules/browser-assets.md).
APT='^[^#]*apt(-get)?( +-[^ ]+)* +'
for wf in ci.yml cross-compile.yml next-major-rehearsal.yml playwright-shell.yml; do
    path="$REPO_ROOT/.github/workflows/$wf"
    check "$wf has no bare apt-get update" \
        "$(grep -nE "${APT}update" "$path" || true)" ""
    # Without this the check above would pass on a file with no apt steps at all.
    installs=$(grep -cE "${APT}install" "$path" || true)
    updates=$(grep -cE '^[^#]*bash \.github/scripts/apt_update\.sh' "$path" || true)
    check "$wf runs apt_update.sh for each of its installs" \
        "$((installs > 0)) $updates" "1 $installs"
done

if [[ "$FAILURES" -gt 0 ]]; then
    echo "$FAILURES check(s) failed" >&2
    exit 1
fi
echo "All checks passed"
