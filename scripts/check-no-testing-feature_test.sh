#!/usr/bin/env bash
# Self-tests for scripts/check-no-testing-feature.sh (#6748).
# Exercises both --run and --static modes against positive, negative,
# dual-marker, missing-marker, NUL-byte, chunk-boundary, CRLF, and error fixtures.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
check="$here/check-no-testing-feature.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
fails=0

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

# 5. Binary whose static marker is disabled, but runtime build-info reports testing=true
cat >"$work/runtime_true_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
printf 'version=0.2.174\ntesting=true\n'
EOF
chmod +x "$work/runtime_true_bin"

expect 1 'reports the '\''testing'\'' feature is ENABLED' 'runtime testing=true fails --run' --run "$work/runtime_true_bin"

# 6. Binary whose static marker is disabled, but build-info exits non-zero
cat >"$work/failing_cmd_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
exit 2
EOF
chmod +x "$work/failing_cmd_bin"

expect 1 'exited 2' 'non-zero build-info exit fails --run' --run "$work/failing_cmd_bin"

# 7. Binary whose build-info prints empty output (must fail closed)
cat >"$work/empty_out_bin" <<'EOF'
#!/usr/bin/env bash
# FREENET_BUILD_FEATURE_TESTING=disabled
exit 0
EOF
chmod +x "$work/empty_out_bin"

expect 1 'did not report testing=false' 'empty build-info output fails --run' --run "$work/empty_out_bin"

# 8. Windows CRLF line endings in build-info output pass --run
cat >"$work/crlf_bin" <<'EOF'
#!/usr/bin/env bash
printf 'version=0.2.174\r\ntesting=false\r\nmarker=FREENET_BUILD_FEATURE_TESTING=disabled\r\n'
EOF
chmod +x "$work/crlf_bin"

expect 0 'testing feature is disabled (mode=run)' 'CRLF build-info output passes --run' --run "$work/crlf_bin"

# 9. Binary payloads with NUL bytes and markers straddling the 4 MiB chunk boundary
python3 - "$work" <<'PY' || exit 1
import os, sys
work = sys.argv[1]
chunk = 4 * 1024 * 1024

# NUL-surrounded disabled marker (catches BSD grep NUL-line truncation)
with open(os.path.join(work, "nul_disabled.bin"), "wb") as f:
    f.write(b"\x00" * 64 + b"FREENET_BUILD_FEATURE_TESTING=disabled" + b"\x00" * 64)

# NUL-surrounded enabled marker
with open(os.path.join(work, "nul_enabled.bin"), "wb") as f:
    f.write(b"\x00" * 64 + b"FREENET_BUILD_FEATURE_TESTING=enabled" + b"\x00" * 64)

# Disabled marker straddling the exact 4 MiB read chunk boundary
disabled = b"FREENET_BUILD_FEATURE_TESTING=disabled"
with open(os.path.join(work, "boundary_disabled.bin"), "wb") as f:
    f.write(b"\x00" * (chunk - 10) + disabled + b"\x00" * 32)

# Enabled marker straddling the exact 4 MiB read chunk boundary
enabled = b"FREENET_BUILD_FEATURE_TESTING=enabled"
with open(os.path.join(work, "boundary_enabled.bin"), "wb") as f:
    f.write(b"\x00" * (chunk - 10) + enabled + b"\x00" * 32)
PY

expect 0 'testing feature is disabled (mode=static)' 'NUL-surrounded disabled marker passes --static' --static "$work/nul_disabled.bin"
expect 1 'FREENET_BUILD_FEATURE_TESTING=enabled' 'NUL-surrounded enabled marker fails --static' --static "$work/nul_enabled.bin"
expect 0 'testing feature is disabled (mode=static)' '4 MiB boundary-straddling disabled marker passes --static' --static "$work/boundary_disabled.bin"
expect 1 'FREENET_BUILD_FEATURE_TESTING=enabled' '4 MiB boundary-straddling enabled marker fails --static' --static "$work/boundary_enabled.bin"

# 10. Non-executable file fails --run, passes --static
cp "$work/clean_bin" "$work/non_exec_bin"
chmod -x "$work/non_exec_bin"
expect 1 'not executable' 'non-executable binary fails --run' --run "$work/non_exec_bin"
expect 0 'testing feature is disabled (mode=static)' 'non-executable binary passes --static' --static "$work/non_exec_bin"

# 11. Usage and missing/empty file errors
: >"$work/empty_file"
expect 64 'usage:' 'missing arguments is a usage error'
expect 64 'usage:' 'unknown mode is a usage error' --bogus "$work/clean_bin"
expect 1 'does not exist or is empty' 'missing file fails' --static "$work/does_not_exist"
expect 1 'does not exist or is empty' 'empty file fails' --static "$work/empty_file"

exit "$fails"
