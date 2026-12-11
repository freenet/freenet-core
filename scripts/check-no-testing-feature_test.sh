#!/usr/bin/env bash
# Self-tests for scripts/check-no-testing-feature.sh (#6748).
# Exercises both --run and --static modes against positive, negative,
# dual-marker, missing-marker, partial-output, NUL-byte, chunk-boundary,
# CRLF (both build-info and Python scanner output), PATH-hijack, and error fixtures.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
check="$here/check-no-testing-feature.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
fails=0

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
    echo "not ok - python3 is required to run check-no-testing-feature_test.sh" >&2
    exit 1
}

# expect EXIT_CODE OUTPUT_SUBSTRING DESCRIPTION -- ARGS...
expect() {
    local want="$1" needle="$2" desc="$3" got output
    shift 3
    output="$(bash "$check" "$@" 2>&1)"
    got=$?
    if [ "$got" -ne "$want" ] || [[ "$output" != *"$needle"* ]]; then
        echo "not ok - $desc (exit $got, wanted $want; needle='$needle')"
        echo "$output"
        fails=1
    else
        echo "ok - $desc"
    fi
}

# 1. Clean release-like executable (disabled marker + testing=false)
cat >"$work/clean_bin" <<'EOF'
#!/usr/bin/env bash
if [ "${1:-}" = "build-info" ]; then
    printf 'version=0.2.174\ngit_commit=abc123\nbuild_timestamp=2026-12-09T00:00:00Z\ntesting=false\nmarker=FREENET_BUILD_FEATURE_TESTING=disabled\n'
    exit 0
fi
exit 2
EOF
chmod +x "$work/clean_bin"

expect 0 'testing feature is disabled (mode=run)' 'clean binary passes --run' --run "$work/clean_bin"
expect 0 'testing feature is disabled (mode=static)' 'clean binary passes --static' --static "$work/clean_bin"

# 2. Testing-enabled executable (enabled marker + testing=true) -> negative test
cat >"$work/testing_bin" <<'EOF'
#!/usr/bin/env bash
if [ "${1:-}" = "build-info" ]; then
    printf 'version=0.2.174\ngit_commit=abc123\nbuild_timestamp=2026-12-09T00:00:00Z\ntesting=true\nmarker=FREENET_BUILD_FEATURE_TESTING=enabled\n'
    exit 0
fi
exit 2
EOF
chmod +x "$work/testing_bin"

expect 1 'FREENET_BUILD_FEATURE_TESTING=enabled' 'testing-enabled binary fails --run' --run "$work/testing_bin"
expect 1 'FREENET_BUILD_FEATURE_TESTING=enabled' 'testing-enabled binary fails --static' --static "$work/testing_bin"

# 3. Dual-marker binary (both disabled and enabled literals present, e.g. from runtime cfg!())
cat >"$work/dual_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=enabled
printf 'testing=false\nmarker=FREENET_BUILD_FEATURE_TESTING=disabled\n'
EOF
chmod +x "$work/dual_bin"

expect 1 'both markers compiled in' 'dual-marker binary fails --static' --static "$work/dual_bin"
expect 1 'both markers compiled in' 'dual-marker binary fails --run' --run "$work/dual_bin"

# 4. Missing-marker binary (must fail closed, never pass vacuously)
cat >"$work/no_marker_bin" <<'EOF'
#!/usr/bin/env bash
printf 'version=0.2.174\ntesting=false\n'
EOF
chmod +x "$work/no_marker_bin"

expect 1 'missing required marker' 'missing-marker binary fails --static' --static "$work/no_marker_bin"
expect 1 'missing required marker' 'missing-marker binary fails --run' --run "$work/no_marker_bin"

# 5. Static marker disabled, runtime reports testing=true / marker=enabled / contradictory lines
cat >"$work/runtime_true_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
printf 'version=0.2.174\ntesting=true\n'
EOF
chmod +x "$work/runtime_true_bin"

expect 1 'reports the '\''testing'\'' feature is ENABLED' 'runtime testing=true fails --run' --run "$work/runtime_true_bin"

# Runtime emits marker=FREENET_BUILD_FEATURE_TESTING=enabled dynamically (assembled
# with %s so static bytes only contain the disabled marker) while testing=false.
cat >"$work/runtime_marker_enabled_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
state="en""abled"
printf 'version=0.2.174\ntesting=false\nmarker=FREENET_BUILD_FEATURE_TESTING=%s\n' "$state"
EOF
chmod +x "$work/runtime_marker_enabled_bin"

expect 1 'reports the '\''testing'\'' feature is ENABLED' 'runtime marker=enabled alone fails --run' --run "$work/runtime_marker_enabled_bin"

# Runtime emits contradictory testing=false AND testing=true lines.
cat >"$work/runtime_contradictory_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
printf 'testing=false\ntesting=true\nmarker=FREENET_BUILD_FEATURE_TESTING=disabled\n'
EOF
chmod +x "$work/runtime_contradictory_bin"

expect 1 'reports the '\''testing'\'' feature is ENABLED' 'contradictory testing=false + testing=true fails --run' --run "$work/runtime_contradictory_bin"

# 6. Partial build-info output (guards against || -> && mutation on required lines)
cat >"$work/only_testing_false_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
printf 'version=0.2.174\ntesting=false\n'
EOF
chmod +x "$work/only_testing_false_bin"

expect 1 'did not report testing=false and marker=' 'testing=false without marker= line fails --run' --run "$work/only_testing_false_bin"

cat >"$work/only_marker_disabled_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
printf 'version=0.2.174\nmarker=FREENET_BUILD_FEATURE_TESTING=disabled\n'
EOF
chmod +x "$work/only_marker_disabled_bin"

expect 1 'did not report testing=false and marker=' 'marker=disabled without testing=false line fails --run' --run "$work/only_marker_disabled_bin"

# 7. Binary whose static marker is disabled, but build-info exits non-zero
cat >"$work/failing_cmd_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
exit 2
EOF
chmod +x "$work/failing_cmd_bin"

expect 1 'exited 2' 'non-zero build-info exit fails --run' --run "$work/failing_cmd_bin"

# 8. Binary whose build-info prints empty output (must fail closed)
cat >"$work/empty_out_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
exit 0
EOF
chmod +x "$work/empty_out_bin"

expect 1 'did not report testing=false' 'empty build-info output fails --run' --run "$work/empty_out_bin"

# 9. Windows CRLF line endings in build-info output AND from Python scanner stdout
cat >"$work/crlf_bin" <<'EOF'
#!/usr/bin/env bash
printf 'version=0.2.174\r\ntesting=false\r\nmarker=FREENET_BUILD_FEATURE_TESTING=disabled\r\n'
EOF
chmod +x "$work/crlf_bin"

expect 0 'testing feature is disabled (mode=run)' 'CRLF build-info output passes --run' --run "$work/crlf_bin"

mkdir -p "$work/crlf_py"
real_python3="$(command -v "$python_bin")"
cat >"$work/crlf_py/python3" <<EOF
#!/usr/bin/env bash
# Emulates native Windows python.exe writing CRLF line endings on stdout,
# using portable awk so this test passes on both Linux and macOS (BSD sed does
# not interpret \\r in replacements).
set -o pipefail
"$real_python3" "\$@" | awk '{ printf "%s\r\n", \$0 }'
EOF
chmod +x "$work/crlf_py/python3"
output="$(PATH="$work/crlf_py:$PATH" bash "$check" --run "$work/clean_bin" 2>&1)"
got=$?
if [ "$got" -eq 0 ] && [[ "$output" == *"testing feature is disabled (mode=run)"* ]]; then
    echo "ok - CRLF Python scanner output passes --run"
else
    echo "not ok - CRLF Python scanner output failed (exit $got): $output"
    fails=1
fi

# Fallback from a failing python3 stub (like Windows Store alias) to `python`
mkdir -p "$work/fallback_py"
cat >"$work/fallback_py/python3" <<'EOF'
#!/usr/bin/env bash
exit 9009
EOF
chmod +x "$work/fallback_py/python3"
ln -s "$real_python3" "$work/fallback_py/python"
output="$(PATH="$work/fallback_py:$PATH" bash "$check" --static "$work/clean_bin" 2>&1)"
got=$?
if [ "$got" -eq 0 ] && [[ "$output" == *"testing feature is disabled (mode=static)"* ]]; then
    echo "ok - failing python3 stub falls back to python"
else
    echo "not ok - python3->python fallback failed (exit $got): $output"
    fails=1
fi

# 10. Bare filename resolves ./<name>, never a poisoned binary earlier on $PATH
mkdir -p "$work/poison_path"
cat >"$work/poison_path/clean_bin" <<'EOF'
#!/usr/bin/env bash
printf 'testing=true\nmarker=FREENET_BUILD_FEATURE_TESTING=enabled\n'
EOF
chmod +x "$work/poison_path/clean_bin"
output="$(cd "$work" && PATH="$work/poison_path:$PATH" bash "$check" --run clean_bin 2>&1)"
got=$?
if [ "$got" -eq 0 ] && [[ "$output" == *"testing feature is disabled (mode=run)"* ]]; then
    echo "ok - bare filename executes ./clean_bin rather than poisoned PATH entry"
else
    echo "not ok - bare filename PATH hijack guard failed (exit $got): $output"
    fails=1
fi

# 11. Binary payloads with NUL bytes and markers straddling the 4 MiB chunk boundary
"$python_bin" - "$work" <<'PY' || exit 1
import os, sys
work = sys.argv[1]
chunk = 4 * 1024 * 1024

# NUL-surrounded disabled marker (catches BSD grep NUL-line truncation)
with open(os.path.join(work, "nul_disabled.bin"), "wb") as f:
    f.write(b"\x00" * 64 + b"FREENET_BUILD_FEATURE_TESTING=disabled" + b"\x00" * 64)

# NUL-surrounded enabled marker
with open(os.path.join(work, "nul_enabled.bin"), "wb") as f:
    f.write(b"\x00" * 64 + b"FREENET_BUILD_FEATURE_TESTING=enabled" + b"\x00" * 64)

# Disabled marker (38 bytes) with 37 bytes in chunk 1 and 1 byte in chunk 2
# (catches any off-by-one overlap reduction below max_len - 1).
disabled = b"FREENET_BUILD_FEATURE_TESTING=disabled"
with open(os.path.join(work, "boundary_disabled.bin"), "wb") as f:
    f.write(b"\x00" * (chunk - (len(disabled) - 1)) + disabled + b"\x00" * 32)

# Enabled marker (37 bytes) with 36 bytes in chunk 1 and 1 byte in chunk 2.
enabled = b"FREENET_BUILD_FEATURE_TESTING=enabled"
with open(os.path.join(work, "boundary_enabled.bin"), "wb") as f:
    f.write(b"\x00" * (chunk - (len(enabled) - 1)) + enabled + b"\x00" * 32)
PY

expect 0 'testing feature is disabled (mode=static)' 'NUL-surrounded disabled marker passes --static' --static "$work/nul_disabled.bin"
expect 1 'FREENET_BUILD_FEATURE_TESTING=enabled' 'NUL-surrounded enabled marker fails --static' --static "$work/nul_enabled.bin"
expect 0 'testing feature is disabled (mode=static)' '4 MiB boundary-straddling disabled marker passes --static' --static "$work/boundary_disabled.bin"
expect 1 'FREENET_BUILD_FEATURE_TESTING=enabled' '4 MiB boundary-straddling enabled marker fails --static' --static "$work/boundary_enabled.bin"

# 12. Non-executable file fails --run, passes --static
cp "$work/clean_bin" "$work/non_exec_bin"
chmod -x "$work/non_exec_bin"
expect 1 'not executable' 'non-executable binary fails --run' --run "$work/non_exec_bin"
expect 0 'testing feature is disabled (mode=static)' 'non-executable binary passes --static' --static "$work/non_exec_bin"

# 13. Usage, empty/missing/directory file errors
: >"$work/empty_file"
expect 64 'usage:' 'missing arguments is a usage error'
expect 64 'usage:' 'one argument is a usage error' --static
expect 64 'usage:' 'three arguments is a usage error' --static "$work/clean_bin" extra
expect 64 'usage:' 'empty binary argument is a usage error' --static ''
expect 64 'usage:' 'unknown mode is a usage error' --bogus "$work/clean_bin"
expect 1 'does not exist or is empty' 'missing file fails' --static "$work/does_not_exist"
expect 1 'does not exist or is empty' 'empty file fails' --static "$work/empty_file"
expect 1 'does not exist or is empty' 'directory path fails' --static "$work"

exit "$fails"
