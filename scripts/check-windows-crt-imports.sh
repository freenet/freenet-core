#!/usr/bin/env bash
# Fail if a Windows binary needs the Visual C++ runtime to start.
#
# Releases up to 1.0.3 imported VCRUNTIME140.dll, which Windows does not ship.
# On a PC where no other program had installed it, freenet.exe did not start at
# all, and freenet.exe is also the installer. The Windows builds now link the C
# runtime statically (`+crt-static`, in cross-compile.yml).
#
# Running the binary in CI cannot detect this, because GitHub's Windows runners
# have the Visual C++ runtime installed. So this reads the import table.
#
# The Universal CRT (ucrtbase.dll, api-ms-win-crt-*.dll) ships with Windows 10
# and later, but importing it means the static runtime was not used, so it fails
# too. Delay-loaded DLLs are not listed by objdump and not checked.
#
# Usage: check-windows-crt-imports.sh EXE...
# OBJDUMP overrides the tool (GNU objdump or llvm-objdump). Used by the test.
set -euo pipefail

FORBIDDEN='^(vcruntime|msvcp|msvcr[0-9]|concrt|vccorlib|vcomp|ucrtbase|api-ms-win-crt-)'

if [ "$#" -eq 0 ]; then
    echo "usage: $0 EXE..." >&2
    exit 64
fi

objdump="${OBJDUMP:-}"
if [ -z "$objdump" ]; then
    objdump="$(command -v objdump || command -v llvm-objdump)" || {
        echo "FAIL: neither objdump nor llvm-objdump is on PATH" >&2
        exit 1
    }
fi

failed=0
for exe in "$@"; do
    # Piped, not stored: GNU objdump prints about 100 MB for freenet.exe. With
    # pipefail, a failing objdump still fails here. A native Windows objdump
    # ends its lines with CRLF.
    if ! imports="$("$objdump" -p "$exe" | awk '$1 == "DLL" && $2 == "Name:" { sub(/\r$/, "", $3); print tolower($3) }')"; then
        echo "FAIL $exe: $objdump could not read it" >&2
        failed=1
        continue
    fi
    # Every Windows program imports kernel32.dll. If it is missing, the import
    # table was not read, and an empty list must not pass.
    if ! grep -qx 'kernel32\.dll' <<<"$imports"; then
        echo "FAIL $exe: kernel32.dll is not among the imports, so the import table was not read" >&2
        failed=1
        continue
    fi
    if bad="$(grep -E "$FORBIDDEN" <<<"$imports")"; then
        echo "FAIL $exe: needs C runtime DLLs: $(tr '\n' ' ' <<<"$bad")" >&2
        echo "     Was it built with target-feature=+crt-static? See the header of $0" >&2
        failed=1
    else
        echo "ok   $exe: no C runtime DLLs imported"
    fi
done

exit "$failed"
