#!/usr/bin/env bash
# Tests for .github/scripts/apt_update.sh, and that the workflows which gate a
# merge or a release use it instead of a bare `apt-get update`.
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

# Stubs: sudo runs its arguments, apt-get records its own and exits $APT_RC.
mkdir "$TEST_TMP/bin"
printf '#!/bin/sh\nexec "$@"\n' > "$TEST_TMP/bin/sudo"
# shellcheck disable=SC2016 # expanded by the stub, not here
printf '#!/bin/sh\necho "$*" >> "$APT_LOG"\nexit "${APT_RC:-0}"\n' > "$TEST_TMP/bin/apt-get"
chmod +x "$TEST_TMP/bin/sudo" "$TEST_TMP/bin/apt-get"
export APT_LOG="$TEST_TMP/apt.log"

run_update() {
    # run_update <sources dir>; prints the exit code
    local rc=0
    : > "$APT_LOG"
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
check "then runs apt-get update once" "$(cat "$APT_LOG")" "update"
check "succeeds when no Microsoft source is listed" "$(run_update "$SOURCES")" "0"
check "keeps the other sources" "$(ls "$SOURCES")" "ubuntu.sources"
check "succeeds when the sources directory is missing" "$(run_update "$TEST_TMP/none")" "0"
check "still updates when the directory is missing" "$(cat "$APT_LOG")" "update"
check "reports a failed apt-get update" "$(APT_RC=100 run_update "$SOURCES")" "100"

# ci.yml holds every required check that uses apt, and cross-compile.yml builds
# the release binaries. The rest of the workflows gate nothing.
for wf in ci.yml cross-compile.yml; do
    path="$REPO_ROOT/.github/workflows/$wf"
    check "$wf has no bare apt-get update" \
        "$(grep -nE '^[^#]*apt(-get)?( +-[^ ]+)* +update' "$path" || true)" ""
    # Without this the check above would pass on a file with no apt steps at all.
    installs=$(grep -cE '^[^#]*apt-get install' "$path" || true)
    updates=$(grep -cE '^[^#]*bash \.github/scripts/apt_update\.sh' "$path" || true)
    check "$wf runs apt_update.sh for each of its installs" \
        "$((installs > 0)) $updates" "1 $installs"
done

if [[ "$FAILURES" -gt 0 ]]; then
    echo "$FAILURES check(s) failed" >&2
    exit 1
fi
echo "All checks passed"
