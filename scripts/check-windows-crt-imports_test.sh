#!/usr/bin/env bash
# Tests for check-windows-crt-imports.sh. A stub stands in for objdump and prints
# the import lists in the fixtures, so no Windows binary or toolchain is needed.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
check="$here/check-windows-crt-imports.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
fails=0

# Called as `objdump -p FILE`. Fails after printing partial*.exe.
cat >"$work/objdump" <<'STUB'
#!/usr/bin/env bash
[ "$1" = -p ] && cat "$2" && [[ "$2" != */partial*.exe ]]
STUB
chmod +x "$work/objdump"

# fixture NAME DLL...
fixture() {
    local name="$1" dll
    shift
    {
        printf '\n%s:     file format pei-x86-64\n\nThe Import Tables:\n' "$name"
        for dll in "$@"; do printf '\tDLL Name: %s\n\tvma:  Hint/Ord Member-Name Bound-To\n' "$dll"; done
    } >"$work/$name"
}

# expect EXIT_CODE OUTPUT_SUBSTRING DESCRIPTION ARGS...
expect() {
    local want="$1" needle="$2" desc="$3" got output
    shift 3
    output="$(OBJDUMP="$work/objdump" bash "$check" "$@" 2>&1)"
    got=$?
    if [ "$got" -ne "$want" ] || [[ "$output" != *"$needle"* ]]; then
        echo "not ok - $desc (exit $got, wanted $want)"
        echo "$output"
        fails=1
    else
        echo "ok - $desc"
    fi
}

fixture static.exe advapi32.dll KERNEL32.dll api-ms-win-core-synch-l1-2-0.dll msvcrt.dll
expect 0 'ok   ' 'a statically linked binary passes' "$work/static.exe"

# What the published 1.0.2 freenet.exe imports.
fixture v1_0_2.exe kernel32.dll VCRUNTIME140.dll VCRUNTIME140_1.dll api-ms-win-crt-heap-l1-1-0.dll
expect 1 'vcruntime140.dll vcruntime140_1.dll api-ms-win-crt-heap-l1-1-0.dll' \
    'the 1.0.2 imports fail and are all named' "$work/v1_0_2.exe"

# One DLL from each group in FORBIDDEN, so removing a group fails here.
for dll in VCRUNTIME140.dll MSVCP140.dll MSVCR120.dll CONCRT140.dll VCCORLIB140.dll VCOMP140.dll \
    ucrtbase.dll api-ms-win-crt-runtime-l1-1-0.dll; do
    fixture one.exe KERNEL32.dll "$dll"
    expect 1 'needs C runtime DLLs' "forbids $dll" "$work/one.exe"
done

sed 's/$/\r/' "$work/v1_0_2.exe" >"$work/crlf_bad.exe"
sed 's/$/\r/' "$work/static.exe" >"$work/crlf_good.exe"
expect 1 'vcruntime140.dll' 'CRLF output is still checked' "$work/crlf_bad.exe"
expect 0 'ok   ' 'CRLF output of a good binary passes' "$work/crlf_good.exe"

expect 1 'vcruntime140.dll' 'one bad binary before a good one fails' "$work/v1_0_2.exe" "$work/static.exe"
expect 1 'vcruntime140.dll' 'one bad binary after a good one fails' "$work/static.exe" "$work/v1_0_2.exe"

fixture empty.exe
expect 1 'was not read' 'an empty import list fails rather than passing' "$work/empty.exe"
expect 1 'could not read' 'a missing file fails' "$work/absent.exe"
cp "$work/static.exe" "$work/partial.exe"
expect 1 'could not read' 'objdump failing after a clean list fails' "$work/partial.exe"
expect 64 'usage' 'no arguments is a usage error'

exit "$fails"
