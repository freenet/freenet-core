#!/usr/bin/env bash
# Fail if a shipped `freenet` binary was built WITH the `testing` feature
# (issue #6748; see the 0.2.81 telemetry blackout in #4606).
#
# `fdev` depends on `freenet` with `features = ["testing"]`. If `freenet` and
# `fdev` are ever compiled in a single cargo invocation (or `testing` is turned
# on by any feature flag or dependency), Cargo resolver-v2 feature unification
# compiles ~500 `#[cfg(feature = "testing")]` / `cfg(any(test, feature = "testing"))`
# sites into the shipped binary.
#
# Modes:
#   --run BINARY     Run `BINARY build-info` AND scan BINARY for the compile-time
#                    marker bytes. Used on every native build/verify runner
#                    (Linux x86_64/arm64, macOS arm64, Windows x86_64, and
#                    macOS x86_64 on the native Intel verify runner).
#   --static BINARY  Scan BINARY for the compile-time marker bytes without
#                    executing it. Used on cross-compile runners that cannot
#                    execute the target binary (macOS x86_64 built on Apple
#                    Silicon).
#
# Both modes are fail-closed:
#   - presence of `FREENET_BUILD_FEATURE_TESTING=enabled` -> FAIL
#   - absence of `FREENET_BUILD_FEATURE_TESTING=disabled` -> FAIL (refuses to
#     pass vacuously on a stripped/wrong binary or if a compiler change drops
#     the marker)
#   - in `--run` mode, `build-info` must also exit 0 and emit exact lines
#     `testing=false` and `marker=FREENET_BUILD_FEATURE_TESTING=disabled`
#     without emitting `testing=true` or `marker=FREENET_BUILD_FEATURE_TESTING=enabled`.
#
# Usage: check-no-testing-feature.sh <--run|--static> BINARY
set -euo pipefail

MARKER_DISABLED="FREENET_BUILD_FEATURE_TESTING=disabled"
MARKER_ENABLED="FREENET_BUILD_FEATURE_TESTING=enabled"
# Stored in a variable so `"${var%"$cr"}"` strips CR portably on macOS Bash 3.2
# as well as Bash 4/5 (double-quoted `$'\r'` is not expanded in Bash 3.2).
cr=$'\r'

usage() {
    echo "usage: $0 <--run|--static> BINARY" >&2
    exit 64
}

if [ "$#" -ne 2 ]; then
    usage
fi

mode="$1"
binary="$2"

case "$mode" in
    --run|--static) ;;
    *) usage ;;
esac

if [ -z "$binary" ]; then
    usage
fi

if [ ! -f "$binary" ] || [ ! -s "$binary" ]; then
    echo "FAIL $binary: binary does not exist or is empty" >&2
    exit 1
fi

find_python3() {
    local candidate
    for candidate in python3 python; do
        if command -v "$candidate" >/dev/null 2>&1 \
            && "$candidate" -c 'import sys; sys.exit(0 if sys.version_info[0] >= 3 else 1)' >/dev/null 2>&1; then
            printf '%s\n' "$candidate"
            return 0
        fi
    done
    return 1
}

python_bin="$(find_python3)" || {
    echo "FAIL $binary: python3 is required to scan binary markers without NUL-byte truncation" >&2
    exit 1
}

# On Windows Git Bash (MSYS2), convert POSIX paths (e.g. /tmp/...) to mixed
# Windows paths (C:/...) so both native Windows python.exe and MSYS2 python
# open the file reliably.
py_binary="$binary"
if command -v cygpath >/dev/null 2>&1; then
    py_binary="$(cygpath -m -- "$binary")"
fi

# Raw binary byte search in 4 MiB chunks with boundary overlap. Unlike BSD grep
# on macOS, this never truncates at NUL bytes in Mach-O / ELF / PE read-only
# data sections and uses constant memory regardless of binary size. Writes raw
# LF bytes to stdout.buffer so native Windows Python does not emit CRLF.
scan_result="$(
    "$python_bin" - "$py_binary" "$MARKER_DISABLED" "$MARKER_ENABLED" <<'PY'
import sys

path, disabled_s, enabled_s = sys.argv[1], sys.argv[2], sys.argv[3]
disabled = disabled_s.encode("ascii")
enabled = enabled_s.encode("ascii")
overlap = max(len(disabled), len(enabled)) - 1
found_disabled = False
found_enabled = False
prev = b""

with open(path, "rb") as f:
    while True:
        chunk = f.read(4 * 1024 * 1024)
        if not chunk:
            break
        buf = prev + chunk
        if not found_disabled and disabled in buf:
            found_disabled = True
        if not found_enabled and enabled in buf:
            found_enabled = True
        prev = buf[-overlap:] if overlap > 0 else b""

sys.stdout.buffer.write(
    f"disabled={int(found_disabled)} enabled={int(found_enabled)}\n".encode("ascii")
)
PY
)" || {
    echo "FAIL $binary: static marker scan failed" >&2
    exit 1
}

# Belt-and-suspenders: strip a trailing CR even if a wrapper/Python emits CRLF.
scan_result="${scan_result%"$cr"}"

has_disabled=0
has_enabled=0
case "$scan_result" in
    "disabled=1 enabled=0")
        has_disabled=1
        has_enabled=0
        ;;
    "disabled=0 enabled=1")
        has_disabled=0
        has_enabled=1
        ;;
    "disabled=1 enabled=1")
        has_disabled=1
        has_enabled=1
        ;;
    "disabled=0 enabled=0")
        has_disabled=0
        has_enabled=0
        ;;
    *)
        echo "FAIL $binary: unexpected marker scan output: $scan_result" >&2
        exit 1
        ;;
esac

if [ "$has_enabled" -eq 1 ]; then
    echo "FAIL $binary: binary contains '$MARKER_ENABLED' (built WITH the 'testing' feature; see #6748 / #4606)" >&2
    if [ "$has_disabled" -eq 1 ]; then
        echo "FAIL $binary: binary ALSO contains '$MARKER_DISABLED' (both markers compiled in)" >&2
    fi
    exit 1
fi

if [ "$has_disabled" -ne 1 ]; then
    echo "FAIL $binary: binary is missing required marker '$MARKER_DISABLED' (refusing to pass vacuously)" >&2
    exit 1
fi

if [ "$mode" = "--run" ]; then
    # Normalize Windows drive/backslash paths on MSYS2 (which turns them into
    # `/c/...`, containing `/`), then prefix any bare filename with `./` so we
    # execute the exact file scanned above rather than another `freenet` earlier
    # on `$PATH`.
    run_binary="$binary"
    if command -v cygpath >/dev/null 2>&1; then
        case "$run_binary" in
            *\\*|[A-Za-z]:*)
                run_binary="$(cygpath -u -- "$run_binary")"
                ;;
        esac
    fi
    case "$run_binary" in
        */*) ;;
        *) run_binary="./$run_binary" ;;
    esac

    if [ ! -x "$run_binary" ]; then
        echo "FAIL $binary: binary is not executable" >&2
        exit 1
    fi

    rc=0
    out="$("$run_binary" build-info)" || rc=$?
    if [ "$rc" -ne 0 ]; then
        echo "FAIL $binary: '$run_binary build-info' exited $rc" >&2
        exit 1
    fi

    saw_testing_false=0
    saw_testing_true=0
    saw_marker_disabled=0
    saw_marker_enabled=0
    while IFS= read -r line || [ -n "$line" ]; do
        line="${line%"$cr"}"
        case "$line" in
            "testing=false") saw_testing_false=1 ;;
            "testing=true") saw_testing_true=1 ;;
            "marker=$MARKER_DISABLED") saw_marker_disabled=1 ;;
            "marker=$MARKER_ENABLED") saw_marker_enabled=1 ;;
        esac
    done <<<"$out"

    if [ "$saw_testing_true" -eq 1 ] || [ "$saw_marker_enabled" -eq 1 ]; then
        echo "FAIL $binary: '$run_binary build-info' reports the 'testing' feature is ENABLED:" >&2
        printf '%s\n' "$out" >&2
        exit 1
    fi

    if [ "$saw_testing_false" -ne 1 ] || [ "$saw_marker_disabled" -ne 1 ]; then
        echo "FAIL $binary: '$run_binary build-info' did not report testing=false and marker=$MARKER_DISABLED:" >&2
        printf '%s\n' "$out" >&2
        exit 1
    fi
fi

echo "ok   $binary: testing feature is disabled (mode=${mode#--})"
