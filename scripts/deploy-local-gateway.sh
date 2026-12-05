#!/bin/bash
# Deploy Freenet Gateway Locally
# Handles stopping service, installing binary, and restarting
#
# This script is designed to be as portable as possible while handling
# platform-specific service management (systemd, launchd, etc.)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Default values
BINARY_PATH=""
SERVICE_NAME="freenet-gateway"
INSTALL_PATH="/usr/local/bin/freenet"
DRY_RUN=false
ALL_INSTANCES=false
VERIFY_VERSION=true

show_help() {
    echo "Deploy Freenet Gateway Locally"
    echo
    echo "Usage: $0 [options]"
    echo
    echo "Options:"
    echo "  --binary PATH       Path to freenet binary (default: auto-detect from cargo build)"
    echo "  --service NAME      Service name (default: freenet-gateway)"
    echo "  --install-path PATH Installation path (default: /usr/local/bin/freenet)"
    echo "  --all-instances     Deploy to gateway + all peer instances (peer-01 to peer-10)"
    echo "  --no-verify         Skip version verification after deployment"
    echo "  --dry-run           Show what would be done without executing"
    echo "  --help              Show this help"
    echo
    echo "Examples:"
    echo "  $0                                    # Deploy to gateway only"
    echo "  $0 --all-instances                   # Deploy to gateway + all 10 peers"
    echo "  $0 --binary ./target/release/freenet # Specify custom binary"
    echo "  $0 --dry-run                         # Preview actions"
    echo
    echo "Supported platforms:"
    echo "  - Linux (systemd)"
    echo "  - macOS (launchd) - planned"
    echo "  - Manual (stops service, copies binary, starts service)"
}

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --binary)
            BINARY_PATH="$2"
            shift 2
            ;;
        --service)
            SERVICE_NAME="$2"
            shift 2
            ;;
        --install-path)
            INSTALL_PATH="$2"
            shift 2
            ;;
        --all-instances)
            ALL_INSTANCES=true
            shift
            ;;
        --no-verify)
            VERIFY_VERSION=false
            shift
            ;;
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        --help|-h)
            show_help
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            show_help
            exit 1
            ;;
    esac
done

# Detect platform
detect_platform() {
    case "$(uname -s)" in
        Linux*)
            echo "linux"
            ;;
        Darwin*)
            echo "macos"
            ;;
        *)
            echo "unknown"
            ;;
    esac
}

# Detect service manager
detect_service_manager() {
    if command -v systemctl &> /dev/null; then
        echo "systemd"
    elif command -v launchctl &> /dev/null; then
        echo "launchd"
    else
        echo "none"
    fi
}

# Check if running with sufficient privileges
check_privileges() {
    if [[ "$DRY_RUN" == "true" ]]; then
        return 0
    fi

    if [[ $EUID -ne 0 ]] && [[ "$INSTALL_PATH" == /usr/* ]]; then
        echo "Error: Installing to $INSTALL_PATH requires root privileges"
        echo "Please run with sudo or specify a different --install-path"
        exit 1
    fi
}

# Auto-detect binary path if not specified
if [[ -z "$BINARY_PATH" ]]; then
    # Try to find the git root
    if GIT_ROOT="$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel 2>/dev/null)"; then
        # Check for custom target-dir in .cargo/config.toml (e.g. shared target directory)
        CARGO_CONFIG="$GIT_ROOT/.cargo/config.toml"
        CUSTOM_TARGET_DIR=""
        if [[ -f "$CARGO_CONFIG" ]]; then
            CUSTOM_TARGET_DIR=$(grep -oP 'target-dir\s*=\s*"\K[^"]+' "$CARGO_CONFIG" 2>/dev/null || true)
        fi

        if [[ -n "$CUSTOM_TARGET_DIR" ]]; then
            BINARY_PATH="$CUSTOM_TARGET_DIR/release/freenet"
        else
            BINARY_PATH="$GIT_ROOT/target/release/freenet"
        fi
    else
        echo "Error: Could not auto-detect binary path. Please specify with --binary"
        exit 1
    fi
fi

# Validate binary exists
if [[ ! -f "$BINARY_PATH" ]]; then
    echo "Error: Binary not found at $BINARY_PATH"
    echo
    echo "You may need to build it first:"
    echo "  cargo build --release -p freenet"
    exit 1
fi

# Get binary version
BINARY_VERSION=$("$BINARY_PATH" --version 2>&1 | grep -o '[0-9]\+\.[0-9]\+\.[0-9]\+' | head -1 || echo "unknown")

PLATFORM=$(detect_platform)
SERVICE_MANAGER=$(detect_service_manager)

echo "Freenet Local Gateway Deployment"
echo "================================="
echo "Platform:        $PLATFORM"
echo "Service Manager: $SERVICE_MANAGER"
echo "Binary:          $BINARY_PATH"
echo "Version:         $BINARY_VERSION"
echo "Install Path:    $INSTALL_PATH"
echo "Service Name:    $SERVICE_NAME"
if [[ "$DRY_RUN" == "true" ]]; then
    echo "Mode:            DRY RUN"
fi
echo

check_privileges

# Wait for binary to be released by all processes
# Units that are restarted later, on their own schedule (#6336), and so keep
# running the OLD binary through the swap. The swap below is rm + cp, which gives
# the new binary a fresh inode, so a process still executing the old inode is
# harmless and must not make us wait.
STAGGERED_UNITS=(freenet-gateway-2.service)

# True if PID belongs to one of the staggered units.
is_staggered_pid() {
    local pid="$1" unit
    for unit in "${STAGGERED_UNITS[@]}"; do
        if sudo grep -q "/$unit\$" "/proc/$pid/cgroup" 2>/dev/null; then
            return 0
        fi
    done
    return 1
}

# PIDs holding $INSTALL_PATH open, excluding the staggered units' processes.
binary_holders() {
    local pid
    local -a pids
    mapfile -t pids < <(sudo lsof -t "$INSTALL_PATH" 2>/dev/null || true)
    for pid in "${pids[@]}"; do
        [[ -n "$pid" ]] || continue
        is_staggered_pid "$pid" || echo "$pid"
    done
}

wait_for_binary_release() {
    local max_wait=30
    local waited=0

    while [[ -n "$(binary_holders)" ]]; do
        if [[ $waited -ge $max_wait ]]; then
            echo "⚠️  Timeout waiting for binary to be released"
            echo "     Processes still using $INSTALL_PATH:"
            sudo lsof "$INSTALL_PATH" || true
            return 1
        fi

        if [[ $waited -eq 0 ]]; then
            echo -n "  Waiting for binary to be released"
        fi
        echo -n "."
        sleep 1
        ((waited++))
    done

    if [[ $waited -gt 0 ]]; then
        echo " ✓"
    fi
    return 0
}

# Service management functions
stop_service() {
    local service_arg="$1"

    case "$SERVICE_MANAGER" in
        systemd)
            if systemctl is-active --quiet "$service_arg.service" 2>/dev/null; then
                echo -n "  Stopping systemd service ($service_arg)... "
                if [[ "$DRY_RUN" == "true" ]]; then
                    echo "[DRY RUN]"
                else
                    # Temporarily disable to prevent auto-restart
                    local was_enabled=false
                    if systemctl is-enabled --quiet "$service_arg.service" 2>/dev/null; then
                        was_enabled=true
                        sudo systemctl disable "$service_arg.service" --quiet
                    fi

                    sudo systemctl stop "$service_arg.service"
                    echo "✓"

                    # Store enabled state for later restoration
                    if [[ "$was_enabled" == "true" ]]; then
                        echo "$service_arg" >> /tmp/freenet-deploy-reenable.list
                    fi
                fi
            else
                echo "  ℹ️  Service $service_arg not running, skipping stop"
            fi
            ;;
        launchd)
            # macOS launchd support
            if launchd_has_service; then
                echo -n "  Stopping launchd service... "
                if [[ "$DRY_RUN" == "true" ]]; then
                    echo "[DRY RUN]"
                else
                    sudo launchctl stop "$SERVICE_NAME"
                    echo "✓"
                fi
            else
                echo "  ℹ️  Service not running, skipping stop"
            fi
            ;;
        none)
            echo "  ⚠️  No service manager detected, cannot stop service automatically"
            echo "     Please manually stop any running freenet processes"
            if [[ "$DRY_RUN" == "false" ]]; then
                echo -n "     Press Enter when ready to continue... "
                read -r
            fi
            ;;
    esac
}

# unit_is_loaded <unit>: ask systemd whether <unit> is loaded and usable.
#
# Return codes (callers MUST handle all four; 3 is never "absent"):
#   0  LoadState=loaded
#   1  LoadState=not-found: definitively no such unit (returned at once)
#   2  the unit exists but cannot be used (masked, bad-setting, error, merged,
#      stub...): returned at once, UNIT_CHECK_DETAIL names the LoadState
#   3  UNKNOWN: systemctl kept failing or printed nothing after all retries
# UNIT_CHECK_DETAIL always holds a human-readable reason after a non-zero return.
#
# Replaces `systemctl list-unit-files X | grep -q X`. Under `set -o pipefail`
# `grep -q` exits on the first match, systemctl can die of SIGPIPE (141) before
# finishing its output, and pipefail turned that into "unit not found" for a
# unit that exists. That is the LIKELY cause of the false "unit file not found"
# seen at the v0.2.172 and v0.2.167 rollouts; it was not reproduced (0/500 at
# idle), and `2>/dev/null` also hid any transient systemctl error, so the
# single query below plus a bounded retry covers both explanations. This is ONE unpiped query. Only stdout is
# compared; stderr is kept apart and only logged. UNIT_CHECK_RETRIES (min 1,
# default 3) and UNIT_CHECK_RETRY_SLEEP (default 1s) tune the retry.
unit_is_loaded() {
    local unit="$1" out="" err="" rc=0 attempt errf
    local tries="${UNIT_CHECK_RETRIES:-3}"
    [[ "$tries" =~ ^[0-9]+$ ]] && ((tries >= 1)) || tries=1
    errf=$(mktemp 2>/dev/null) || errf=/dev/null
    UNIT_CHECK_DETAIL=""
    for ((attempt = 1; attempt <= tries; attempt++)); do
        rc=0
        out=$(systemctl show -p LoadState --value "$unit" 2>"$errf") || rc=$?
        err=$(head -c 400 "$errf" 2>/dev/null | tr '\n\r' '  ' || true)
        out="${out//[$'\r\n']/ }"
        if [[ $rc -eq 0 ]]; then
            case "$out" in
                loaded) [[ "$errf" == /dev/null ]] || rm -f "$errf"; return 0 ;;
                not-found)
                    [[ "$errf" == /dev/null ]] || rm -f "$errf"
                    UNIT_CHECK_DETAIL="LoadState=not-found"
                    return 1 ;;
                masked | bad-setting | error | merged | stub)
                    [[ "$errf" == /dev/null ]] || rm -f "$errf"
                    UNIT_CHECK_DETAIL="LoadState=$out (the unit exists but cannot be used)"
                    echo "  unit_is_loaded($unit): $UNIT_CHECK_DETAIL" >&2
                    return 2 ;;
            esac
        fi
        UNIT_CHECK_DETAIL="systemctl show rc=$rc stdout='$out' stderr='$err'"
        echo "  unit_is_loaded($unit): attempt $attempt/$tries: $UNIT_CHECK_DETAIL" >&2
        if ((attempt < tries)); then sleep "${UNIT_CHECK_RETRY_SLEEP:-1}"; fi
    done
    [[ "$errf" == /dev/null ]] || rm -f "$errf"
    return 3
}

# launchd_has_service: is $SERVICE_NAME known to launchctl? Captures the list
# first: `launchctl list | grep -q` under pipefail reads a present service as
# absent when grep exits before launchctl finishes writing (SIGPIPE).
launchd_has_service() {
    local listing
    listing=$(launchctl list 2>/dev/null) || true
    grep -q "$SERVICE_NAME" <<<"$listing"
}

start_service() {
    local service_arg="$1"

    case "$SERVICE_MANAGER" in
        systemd)
            # Check if unit file exists by querying systemctl directly
            local unit_rc=0
            unit_is_loaded "$service_arg.service" || unit_rc=$?
            if [[ $unit_rc -eq 2 ]]; then
                # Exists but unusable (masked etc.). Do NOT abort (set -e): with
                # --all-instances the later units were already stopped (and
                # disabled) and would stay down. Record the failure, keep
                # starting the rest, fail at the end.
                echo "  ❌ Cannot start $service_arg: $UNIT_CHECK_DETAIL"
                echo "     $service_arg was left STOPPED, and DISABLED if it was enabled before this deploy."
                START_FAILED=true
                return 0
            fi
            if [[ $unit_rc -eq 3 ]]; then
                # UNKNOWN: systemctl kept failing, but the unit almost certainly
                # exists. Re-enable and try to start it anyway; only a failed
                # start counts as a failure.
                echo "  ⚠️  State of $service_arg unknown ($UNIT_CHECK_DETAIL); attempting to start it anyway"
                if [[ "$DRY_RUN" != "true" ]]; then
                    if [[ -f /tmp/freenet-deploy-reenable.list ]] && grep -q "^$service_arg$" /tmp/freenet-deploy-reenable.list; then
                        sudo systemctl enable "$service_arg.service" --quiet || true
                    fi
                    if sudo systemctl start "$service_arg.service"; then
                        echo "  Starting systemd service ($service_arg)... ✓"
                    else
                        echo "  ❌ Starting $service_arg failed"
                        START_FAILED=true
                    fi
                fi
                return 0
            fi
            if [[ $unit_rc -eq 0 ]]; then
                echo -n "  Starting systemd service ($service_arg)... "
                if [[ "$DRY_RUN" == "true" ]]; then
                    echo "[DRY RUN]"
                else
                    # Re-enable if it was enabled before
                    if [[ -f /tmp/freenet-deploy-reenable.list ]] && grep -q "^$service_arg$" /tmp/freenet-deploy-reenable.list; then
                        sudo systemctl enable "$service_arg.service" --quiet
                    fi

                    sudo systemctl start "$service_arg.service"
                    echo "✓"
                fi
            else
                echo "  ⚠️  Service unit file not found for $service_arg, cannot start automatically"
                echo "     Start manually with: $INSTALL_PATH [args]"
            fi
            ;;
        launchd)
            if launchd_has_service; then
                echo -n "  Starting launchd service... "
                if [[ "$DRY_RUN" == "true" ]]; then
                    echo "[DRY RUN]"
                else
                    sudo launchctl start "$SERVICE_NAME"
                    echo "✓"
                fi
            else
                echo "  ⚠️  Service not configured, cannot start automatically"
                echo "     Start manually with: $INSTALL_PATH [args]"
            fi
            ;;
        none)
            echo "  ℹ️  No service manager detected"
            echo "     Start manually with: $INSTALL_PATH [args]"
            ;;
    esac
}

verify_service() {
    local service_arg="$1"
    local expected_version="$2"
    local retry_count="${3:-0}"
    local max_retries=2

    case "$SERVICE_MANAGER" in
        systemd)
            # Check if unit file exists by querying systemctl directly.
            #
            # If the unit file is NOT found we must treat that as a verification
            # FAILURE (return 1), not silently fall through to a 0 exit. A
            # missing unit means the service this deploy is supposed to manage
            # cannot be confirmed running — reporting success here is exactly
            # the false-success class that left nova "deployed" with a dead
            # gateway on 2026-06-18 (#4492).
            local unit_rc=0
            unit_is_loaded "$service_arg.service" || unit_rc=$?
            if [[ $unit_rc -eq 1 ]]; then
                echo "  ⚠️  Service unit file not found for $service_arg; cannot verify it is running"
                echo "     This deploy CANNOT be confirmed — treating as a verification failure."
                return 1
            elif [[ $unit_rc -ne 0 ]]; then
                echo "  ⚠️  Cannot determine the state of $service_arg.service: $UNIT_CHECK_DETAIL"
                echo "     This deploy CANNOT be confirmed — treating as a verification failure."
                return 1
            fi
            echo -n "  Verifying service status ($service_arg)... "
            sleep 3  # Give service time to start

            if systemctl is-active --quiet "$service_arg.service"; then
                # Declared up front (default "unknown") for two reasons:
                # (1) the success summary's `✓ Binary: $running_binary` no
                #     longer trips `set -u` when no freenet PID is found
                #     (previously this aborted the deploy with an "unbound
                #     variable" error from inside the success path), and
                # (2) "unknown" is the sentinel for "could not identify a live
                #     freenet process", which the check below treats as a
                #     verification FAILURE rather than success.
                local running_binary="unknown"
                # Identify the running process for THIS unit. Prefer the unit's
                # own MainPID (authoritative and scoped to $service_arg) so a
                # live process from a DIFFERENT instance can't bless this unit
                # when it is active-but-exited — a real risk on multi-instance
                # hosts, where a global `pgrep` would match the wrong process.
                # Fall back to the global pgrep only when MainPID is
                # unavailable/0 (e.g. an ExecStart wrapper whose MainPID points
                # at the shell rather than the freenet child).
                # `|| true`: a non-zero exit (systemctl error / no MainPID)
                # must yield an empty result, NOT abort the function via
                # `set -e`. We handle "no PID" explicitly below.
                local freenet_pid
                freenet_pid=$(systemctl show -p MainPID --value "$service_arg.service" 2>/dev/null || true)

                if [[ -z "$freenet_pid" ]] || [[ "$freenet_pid" == "0" ]]; then
                    # Fallback: locate the freenet process by command line. This
                    # is global, so on a multi-instance host it can match a
                    # process belonging to a DIFFERENT unit. We therefore
                    # attribute each candidate to THIS unit via its cgroup
                    # (systemd places each unit's processes under
                    # .../<unit>.service/...) and pick the FIRST candidate that
                    # belongs to $service_arg. Iterating all matches (not just
                    # the first) matters on multi-instance hosts: if the first
                    # pgrep hit is a sibling's process, a later hit may still be
                    # this unit's. If none belongs to this unit (or the cgroup
                    # can't be read), freenet_pid stays empty → fail closed,
                    # rather than blessing this (active-but-exited) unit with a
                    # sibling's live process.
                    #
                    # The pattern uses ERE alternation `(A|B)` (pgrep -f uses
                    # ERE). It matches the freenet gateway command line, which is
                    # `freenet network ... --is-gateway ...`.
                    #
                    # `|| true`: pgrep exits non-zero when it finds no match,
                    # which under `set -euo pipefail` would otherwise abort the
                    # function here (skipping the active-but-no-process handling
                    # below). An empty match list is the intended "not found".
                    local candidate_pid
                    while IFS= read -r candidate_pid; do
                        [[ -z "$candidate_pid" ]] && continue
                        # Fixed-string match (`-F`): the unit token is matched
                        # literally so the `.` in `<unit>.service` is not a regex
                        # wildcard, and `freenet-gateway.service` does not match
                        # a sibling like `freenet-gateway-hector.service` (the
                        # `-` vs `.` boundary differs).
                        local candidate_cgroup
                        candidate_cgroup=$(sudo cat "/proc/$candidate_pid/cgroup" 2>/dev/null || true)
                        if grep -qF "$service_arg.service" <<<"$candidate_cgroup"; then
                            freenet_pid="$candidate_pid"
                            break
                        fi
                    done < <(pgrep -f "freenet.*network|freenet.*--is-gateway" || true)
                    # If no candidate was attributed to this unit, clear the
                    # leftover MainPID "0"/"" so the active-but-no-process branch
                    # below fires.
                    if [[ "$freenet_pid" == "0" ]]; then
                        freenet_pid=""
                    fi
                fi

                if [[ -n "$freenet_pid" ]] && [[ "$freenet_pid" != "0" ]]; then
                    # CRITICAL: Verify the RUNNING process is using the correct
                    # binary. running_binary is already declared above; just
                    # reassign it here.
                    running_binary=$(sudo readlink -f /proc/$freenet_pid/exe 2>/dev/null || echo "unknown")
                    local expected_binary=$(readlink -f "$INSTALL_PATH" 2>/dev/null || echo "$INSTALL_PATH")

                    # Handle case where binary is bash (wrapper script) - look for freenet specifically
                    if [[ "$running_binary" == *"/bash"* ]] || [[ "$running_binary" == *"/sh"* ]]; then
                        # Find the actual freenet process spawned by the wrapper
                        local child_pid=$(pgrep -P "$freenet_pid" -f freenet 2>/dev/null | head -1)
                        if [[ -n "$child_pid" ]]; then
                            running_binary=$(sudo readlink -f /proc/$child_pid/exe 2>/dev/null || echo "unknown")
                            freenet_pid="$child_pid"
                        else
                            # Try to find any freenet process
                            # Skip the staggered companion's process: it keeps the old binary on
                            # purpose and must not be mistaken for this unit's.
                            local any_freenet="" cand
                            while IFS= read -r cand; do
                                [[ -n "$cand" ]] || continue
                                if ! is_staggered_pid "$cand"; then any_freenet="$cand"; break; fi
                            done < <(pgrep -f "$INSTALL_PATH" || true)
                            if [[ -n "$any_freenet" ]]; then
                                running_binary=$(sudo readlink -f /proc/$any_freenet/exe 2>/dev/null || echo "unknown")
                                freenet_pid="$any_freenet"
                            fi
                        fi
                    fi

                    if [[ "$running_binary" != "unknown" ]] && [[ "$running_binary" != "$expected_binary" ]]; then
                        echo "✗"
                        echo "  ⚠️  CRITICAL: Running process using DIFFERENT binary!"
                        echo "     Running process (PID $freenet_pid) uses: $running_binary"
                        echo "     Expected (installed at):                 $expected_binary"

                        if [[ $retry_count -lt $max_retries ]]; then
                            echo "  🔄 Auto-restarting service to fix..."
                            sudo systemctl restart "$service_arg.service"
                            sleep 2
                            # Recursive retry
                            verify_service "$service_arg" "$expected_version" $((retry_count + 1))
                            return $?
                        else
                            echo "  ❌ Failed after $max_retries restart attempts"
                            echo "     Manual intervention required."
                            return 1
                        fi
                    fi
                fi

                # The unit is `active`, but `active` alone is NOT proof the
                # gateway is actually running the new binary: a `Type=oneshot`
                # / `RemainAfterExit` misconfig, or a unit whose ExecStart
                # forked and exited, reads as `active (exited)` with no live
                # process. We must positively identify a running freenet
                # process (above) before blessing the deploy — otherwise we'd
                # reproduce the very false-success this fix exists to close,
                # just one rung up (#4492). If neither pgrep nor MainPID found
                # a non-zero PID, running_binary is still "unknown": fail.
                if [[ "$running_binary" == "unknown" ]]; then
                    echo "✗"
                    echo "  ⚠️  Service unit is active but no running freenet process could be found"
                    echo "     (active-but-no-process, e.g. a unit that forked-and-exited)."
                    echo "     Cannot confirm the gateway is running the new binary."

                    if [[ $retry_count -lt $max_retries ]]; then
                        echo "  🔄 Restarting and re-checking..."
                        sudo systemctl restart "$service_arg.service"
                        sleep 2
                        verify_service "$service_arg" "$expected_version" $((retry_count + 1))
                        return $?
                    fi
                    return 1
                fi

                # Verify the binary version on disk matches expected
                local disk_version=$("$INSTALL_PATH" --version 2>&1 | grep -o '[0-9]\+\.[0-9]\+\.[0-9]\+' | head -1 || echo "unknown")

                # Verify version matches
                if [[ "$VERIFY_VERSION" == "true" ]] && [[ "$expected_version" != "unknown" ]] && [[ "$disk_version" != "$expected_version" ]]; then
                    echo "✗"
                    echo "  ⚠️  Version mismatch!"
                    echo "     Expected: $expected_version"
                    echo "     Got:      $disk_version"
                    return 1
                fi

                echo "✓"
                echo "  ✓ Version: $disk_version"
                echo "  ✓ Service: Running (PID ${freenet_pid:-unknown})"
                echo "  ✓ Binary:  $running_binary"
                # Positively confirmed: service active, a live freenet process
                # on the correct binary, matching version. This is the ONLY
                # success path — make the 0 exit explicit so a future edit
                # can't accidentally fall through to it.
                return 0
            else
                echo "✗"
                echo "  ⚠️  Service failed to start"
                echo "     Check logs with: sudo journalctl -u $service_arg.service -n 50"

                if [[ $retry_count -lt $max_retries ]]; then
                    echo "  🔄 Retrying start..."
                    sudo systemctl start "$service_arg.service"
                    sleep 2
                    verify_service "$service_arg" "$expected_version" $((retry_count + 1))
                    return $?
                fi
                return 1
            fi
            ;;
        launchd)
            # launchd verification is not automated; we cannot positively
            # confirm the service is running the new binary. Return success to
            # preserve the existing manual-deploy behaviour on macOS, but make
            # the lack of verification explicit. The automated release-agent
            # path is systemd-only (nova), and gateway-auto-update.sh adds
            # an independent is-active gate on top of this (#4492), so the
            # unverified launchd path is not on the automated update chain.
            echo "  ℹ️  Manual verification required for launchd"
            echo "     Check with: launchctl list | grep $SERVICE_NAME"
            return 0
            ;;
        none)
            echo "  ℹ️  Manual verification required (no service manager detected)"
            return 0
            ;;
    esac
}

# Determine which services to deploy
START_FAILED=false
SERVICES_TO_DEPLOY=("$SERVICE_NAME")
if [[ "$ALL_INSTANCES" == "true" ]]; then
    SERVICES_TO_DEPLOY=(freenet-gateway freenet-peer-{01..10})
fi

# Clear reenable list from previous runs
rm -f /tmp/freenet-deploy-reenable.list

# Main deployment steps
echo "Deployment Steps:"
echo

# Stop all services
for service in "${SERVICES_TO_DEPLOY[@]}"; do
    stop_service "$service"
done

# Wait for binary to be released
if [[ "$DRY_RUN" == "false" ]]; then
    wait_for_binary_release || {
        echo "⚠️  Failed to wait for binary release. Proceeding anyway..."
    }
fi

echo -n "  Installing binary to $INSTALL_PATH... "
if [[ "$DRY_RUN" == "true" ]]; then
    echo "[DRY RUN]"
else
    # Backup existing binary if it exists
    if [[ -f "$INSTALL_PATH" ]]; then
        sudo cp "$INSTALL_PATH" "$INSTALL_PATH.backup"
    fi

    # Remove old binary first
    sudo rm -f "$INSTALL_PATH"

    sudo cp "$BINARY_PATH" "$INSTALL_PATH"
    sudo chmod 755 "$INSTALL_PATH"

    # Set ownership based on platform
    if [[ "$PLATFORM" == "linux" ]]; then
        sudo chown root:root "$INSTALL_PATH"
    elif [[ "$PLATFORM" == "macos" ]]; then
        sudo chown root:wheel "$INSTALL_PATH"
    fi

    echo "✓"
fi

# Start all services
for service in "${SERVICES_TO_DEPLOY[@]}"; do
    start_service "$service"
done

# Verify services
VERIFICATION_FAILED=false
if [[ "$DRY_RUN" == "false" ]] && [[ "$SERVICE_MANAGER" == "systemd" ]]; then
    echo
    for service in "${SERVICES_TO_DEPLOY[@]}"; do
        if ! verify_service "$service" "$BINARY_VERSION"; then
            VERIFICATION_FAILED=true
        fi
    done
fi

# A unit that could not be started is a failed deploy even where verification
# is skipped (dry run) or would not notice.
[[ "$START_FAILED" == "true" ]] && VERIFICATION_FAILED=true

# Exit with error if verification failed
if [[ "$VERIFICATION_FAILED" == "true" ]]; then
    echo
    echo "❌ DEPLOYMENT VERIFICATION FAILED"
    echo "   Some services are not running the correct binary version."
    echo "   This can cause version incompatibility errors with peers."
    echo
    echo "   Try manually restarting: sudo systemctl restart $SERVICE_NAME"
    exit 1
fi

# Clean up reenable list
rm -f /tmp/freenet-deploy-reenable.list

echo
echo "✅ Deployment complete!"
echo
echo "Installed: $INSTALL_PATH (v$BINARY_VERSION)"

if [[ -f "$INSTALL_PATH.backup" ]]; then
    echo "Backup:    $INSTALL_PATH.backup"
fi

# Check for PATH shadowing - warn if 'freenet' in PATH resolves to a different binary
if command -v freenet &>/dev/null; then
    PATH_BINARY=$(command -v freenet)
    if [[ "$PATH_BINARY" != "$INSTALL_PATH" ]]; then
        echo
        echo "⚠️  WARNING: PATH shadowing detected!"
        echo "   'freenet' command resolves to: $PATH_BINARY"
        echo "   But we installed to:           $INSTALL_PATH"
        echo
        echo "   This can cause confusion when checking versions."
        echo "   The service uses the correct binary, but 'freenet --version'"
        echo "   from your shell may show a different (possibly stale) version."
        echo
        echo "   To fix: Remove the shadowing binary or update your PATH."
        PATH_VERSION=$("$PATH_BINARY" --version 2>&1 | grep -o '[0-9]\+\.[0-9]\+\.[0-9]\+' | head -1 || echo "unknown")
        INSTALLED_VERSION=$("$INSTALL_PATH" --version 2>&1 | grep -o '[0-9]\+\.[0-9]\+\.[0-9]\+' | head -1 || echo "unknown")
        echo "   PATH binary version:      $PATH_VERSION"
        echo "   Installed binary version: $INSTALLED_VERSION"
    fi
fi

case "$SERVICE_MANAGER" in
    systemd)
        echo
        echo "Useful commands:"
        echo "  sudo systemctl status $SERVICE_NAME.service     # Check status"
        echo "  sudo journalctl -u $SERVICE_NAME.service -f    # Follow logs"
        echo "  sudo systemctl restart $SERVICE_NAME.service   # Restart"
        ;;
    launchd)
        echo
        echo "Useful commands:"
        echo "  launchctl list | grep $SERVICE_NAME            # Check status"
        echo "  sudo launchctl start $SERVICE_NAME             # Start"
        echo "  sudo launchctl stop $SERVICE_NAME              # Stop"
        ;;
    none)
        echo
        echo "Start manually with:"
        echo "  $INSTALL_PATH [args]"
        ;;
esac
