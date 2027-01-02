#!/usr/bin/env bash
# Tests for scripts/hdiutil_retry.sh, against a stub hdiutil.
#
# Run manually with: bash scripts/hdiutil_retry_test.sh

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/hdiutil_retry.sh
source "$REPO_ROOT/scripts/hdiutil_retry.sh"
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

# The stub keeps the attached images in $ATTACHED, one "<disk> <image>" per
# line, and logs its calls. The first $FAIL_TIMES calls of create, attach, or
# detach by mount point fail; an attach that fails leaves its image attached if
# $LEAVES_ATTACHED is set, and while it is, attach keeps failing.
mkdir "$TEST_TMP/bin"
cat > "$TEST_TMP/bin/hdiutil" <<'STUB'
#!/usr/bin/env bash
echo "$*" >> "$CALLS"
busy() { echo "hdiutil: $1 failed - Resource busy" >&2; exit 1; }
case "$1 ${3:-}" in
    "info ")
        [[ -z "${INFO_FAILS:-}" ]] || exit 1
        printf 'framework       : 683\ndriver          : 26.0\n'
        while read -r disk image; do
            echo "================================================"
            printf 'image-path      : /private%s\nimage-type      : read-only\nprocess ID      : 84139\n' "$image"
            printf '%s\tGUID_partition_scheme\t\n%ss1\tApple_HFS\t/private/mnt\n' "$disk" "$disk"
        done < "$ATTACHED"
        exit 0 ;;
    "detach /dev/"*)
        [[ -z "${STUCK:-}" ]] || busy detach
        sed -i.bak "\\|^$3 |d" "$ATTACHED"
        exit 0 ;;
esac
[[ "$1" != attach ]] || ! grep -qF "${*: -1}" "$ATTACHED" || busy attach
if [[ "$(grep -vc '^info\|/dev/' "$CALLS")" -le "$FAIL_TIMES" ]]; then
    [[ -z "${LEAVES_ATTACHED:-}" ]] || echo "/dev/disk4 ${*: -1}" >> "$ATTACHED"
    busy "$1"
fi
STUB
printf '#!/bin/sh\n' > "$TEST_TMP/bin/sleep"
chmod +x "$TEST_TMP/bin/hdiutil" "$TEST_TMP/bin/sleep"
export PATH="$TEST_TMP/bin:$PATH" CALLS="$TEST_TMP/calls" ATTACHED="$TEST_TMP/attached"

DIR=/var/folders/T/tmp.abc
OTHER="/dev/disk9 /var/folders/T/tmp.other/Other.dmg"

run() {
    # run <disks attached before> <hdiutil arguments...>; prints
    # "<exit code> <tries> <disks attached after>"
    local rc=0 before="$1"
    shift
    : > "$CALLS"
    printf '%s\n' "$before" > "$ATTACHED"
    hdiutil_retry "$DIR" "$@" > "$TEST_TMP/out" 2>&1 || rc=$?
    echo "$rc $(grep -vc '^info\|/dev/' "$CALLS") $(cut -d' ' -f1 "$ATTACHED" | paste -sd, -)"
}
attach=(attach -mountpoint "$DIR/mnt" "$DIR/Freenet.dmg")
detach=(detach -force "$DIR/mnt")
export FAIL_TIMES=0

check "a success needs one try" "$(run "$OTHER" "${attach[@]}")" "0 1 /dev/disk9"
check "a success prints nothing" "$(cat "$TEST_TMP/out")" ""
check "retries a create that fails" "$(FAIL_TIMES=2 run "$OTHER" create "$DIR/Freenet.dmg")" "0 3 /dev/disk9"
check "prints why each try failed" \
    "$(grep -c 'hdiutil create failed (try [12] of 10): hdiutil: create failed - Resource busy' "$TEST_TMP/out")" "2"
check "the last try counts" "$(FAIL_TIMES=9 run "$OTHER" "${attach[@]}")" "0 10 /dev/disk9"

# PR #7120: the disk image could not be mounted in 10 tries, and the log did
# not say why.
check "gives up after 10 tries" "$(FAIL_TIMES=10 run "$OTHER" "${attach[@]}")" "1 10 /dev/disk9"
check "prints hdiutil's error when it gives up" \
    "$(grep -c 'try 10 of 10): hdiutil: attach failed - Resource busy' "$TEST_TMP/out")" "1"
check "prints hdiutil info when it gives up" \
    "$(grep -A9 -- '--- hdiutil info ---' "$TEST_TMP/out" | grep -c 'image-path .*tmp.other')" "1"

check "detaches what a failed attach left behind, and no other image" \
    "$(LEAVES_ATTACHED=1 FAIL_TIMES=1 run "$OTHER" "${attach[@]}")" "0 2 /dev/disk9"
check "detaches by disk if the mount point cannot be detached" \
    "$(FAIL_TIMES=10 run "$OTHER"$'\n'"/dev/disk4 $DIR/Freenet.dmg" "${detach[@]}")" "0 1 /dev/disk9"
check "a detach fails if the image stays attached" \
    "$(STUCK=1 FAIL_TIMES=10 run "/dev/disk4 $DIR/Freenet.dmg" "${detach[@]}")" "1 10 /dev/disk4"
check "a detach fails if hdiutil info cannot tell what is attached" \
    "$(INFO_FAILS=1 FAIL_TIMES=10 run "/dev/disk4 $DIR/Freenet.dmg" "${detach[@]}")" "1 10 /dev/disk4"

if [[ "$FAILURES" -gt 0 ]]; then
    echo "$FAILURES check(s) failed" >&2
    exit 1
fi
echo "All checks passed"
