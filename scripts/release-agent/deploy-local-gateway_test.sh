#!/usr/bin/env bash
# Regression test for deploy-local-gateway.sh::verify_service (#4492).
#
# This is the function that actually regressed in production on 2026-06-18: a
# stale copy on nova swallowed its verify failure and exited 0 while the
# gateway service was dead. The repo copy is fixed, but verify_service had
# several return-0 fall-throughs worth pinning so they don't come back:
#   - service NOT active                       → exit 1
#   - systemd unit file not found              → exit 1
#   - active but NO running freenet process    → exit 1 (active-but-exited)
#   - active + correct binary + version match  → exit 0  (the only success)
#
# Strategy: run the REAL deploy-local-gateway.sh end-to-end with stub
# systemctl/sudo/pgrep/lsof on PATH and a throwaway --install-path, then assert
# the script's overall exit code (verify_service's result propagates to it via
# VERIFICATION_FAILED → exit 1). No real systemd, no root, no network.
#
# Run manually: bash scripts/release-agent/deploy-local-gateway_test.sh
# Also wired into CI (the Fmt job in .github/workflows/ci.yml).

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_SH="$SCRIPT_DIR/../deploy-local-gateway.sh"

if [[ ! -x "$DEPLOY_SH" ]]; then
    echo "FAIL: $DEPLOY_SH not found or not executable" >&2
    exit 1
fi

FAILURES=0
pass() { echo "ok   - $1"; }
fail() { echo "FAIL - $1" >&2; FAILURES=$((FAILURES + 1)); }

# Hard-fail on any fixture-setup error (e.g. a read-only /tmp where mktemp/mkdir
# fail). The body intentionally avoids `set -e` (assertions run in `if`
# conditions and must keep going after a failure), so a broken harness could
# otherwise let a negative-case assertion pass vacuously — guard setup
# explicitly.
TMP="$(mktemp -d)" || { echo "FAIL: mktemp -d failed (is /tmp writable?)" >&2; exit 1; }
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin" "$TMP/install" || { echo "FAIL: could not create $TMP dirs" >&2; exit 1; }

# Fake freenet binary that reports the target version. Used both as the source
# --binary and (after the script copies it) as the installed binary.
cat > "$TMP/source-binary" <<'EOF'
#!/bin/bash
echo "freenet 0.2.78"
EOF
chmod +x "$TMP/source-binary"

# Stub `sudo`: chown is a no-op (we are not root and INSTALL_PATH is in tmp);
# `readlink` is intercepted to report the installed path so the running-binary
# check matches; `cat /proc/<pid>/cgroup` is answered from $TMP/cgroup-content
# so a test can control whether the pgrep-fallback candidate is attributed to
# the target unit; everything else execs through.
cat > "$TMP/bin/sudo" <<EOF
#!/bin/bash
[[ "\$1" == "-n" || "\$1" == "--non-interactive" ]] && shift
case "\$1" in
  chown) exit 0 ;;
  readlink) echo "$TMP/install/freenet"; exit 0 ;;
  cat)
    # Only the cgroup read is modelled: "/proc/<pid>/cgroup". Return per-PID
    # content from \$TMP/cgroup-<pid> if the test set it, else the default
    # \$TMP/cgroup-content. Lets a multi-candidate test give each PID a
    # different unit cgroup.
    proc_path="\$2"
    pid=\$(printf '%s' "\$proc_path" | sed -n 's#^/proc/\([0-9]*\)/cgroup\$#\1#p')
    if [[ -n "\$pid" && -f "$TMP/cgroup-\$pid" ]]; then
        cat "$TMP/cgroup-\$pid"
    else
        cat "$TMP/cgroup-content" 2>/dev/null || true
    fi
    # Optionally die of SIGPIPE after writing, like a producer whose consumer
    # (grep -q) has already exited: a pipe-into-grep consumer of this read sees 141.
    [[ -f "$TMP/cgroup-sigpipe" ]] && { trap - PIPE; kill -PIPE \$\$; }
    exit 0
    ;;
  *) exec "\$@" ;;
esac
EOF
chmod +x "$TMP/bin/sudo"
# Default cgroup content: belongs to the target unit (so the fallback-path
# candidate, if used, is attributed to this unit). Tests that exercise a
# foreign process overwrite this.
echo "0::/system.slice/freenet-gateway.service" > "$TMP/cgroup-content"

# `sleep` stub: deploy-local-gateway.sh sleeps 1-3s between service-state polls
# and its stubs answer instantly, so the real sleeps only add up (48s of the Fmt
# job's ~4 min, which has a 5 min limit, #5942). Nothing here measures elapsed
# time, only exit codes and output.
printf '#!/bin/bash\nexit 0\n' > "$TMP/bin/sleep"
chmod +x "$TMP/bin/sleep"

# `lsof` stub: binary is never busy.
printf '#!/bin/bash\nexit 1\n' > "$TMP/bin/lsof"
chmod +x "$TMP/bin/lsof"

export PATH="$TMP/bin:$PATH"

# Write a systemctl stub for a given is-active state, unit-file presence, and
# MainPID. $1=is-active-exit (0=active), $2=unit-found (true/false),
# $3=mainpid.
write_systemctl() {
    local active_exit="$1" unit_found="$2" mainpid="$3"
    local unit_line=":"
    [[ "$unit_found" == "true" ]] && unit_line='echo "freenet-gateway.service enabled"'
    cat > "$TMP/bin/systemctl" <<EOF
#!/bin/bash
case "\$1" in
  is-active)
    [[ "\$*" == *"--quiet"* ]] || echo "active"
    exit $active_exit
    ;;
  # Legacy query (the old list-unit-files|grep -q form): emit the line, then die
  # of SIGPIPE like systemctl does when grep -q closes the pipe early. Any code
  # still using that form sees status 141 under pipefail => false negative.
  list-unit-files) $unit_line ; trap - PIPE; kill -PIPE \$\$ ;;
  is-enabled) [[ -f "$TMP/is-enabled-yes" ]] && exit 0; exit 1 ;;
  show)
    if [[ "\$*" == *LoadState* ]]; then
      n=\$(cat "$TMP/loadstate-calls" 2>/dev/null || echo 0); n=\$((n+1)); echo \$n > "$TMP/loadstate-calls"
      if [[ -f "$TMP/loadstate-fail-first" && \$n -le \$(cat "$TMP/loadstate-fail-first") ]]; then
        echo "Failed to connect to bus: transient" >&2 ; exit 1
      fi
      [[ -f "$TMP/loadstate-stderr" ]] && cat "$TMP/loadstate-stderr" >&2
      u="\${@: -1}"
      if [[ -f "$TMP/loadstate-value-\$u" ]]; then cat "$TMP/loadstate-value-\$u"
      elif [[ -f "$TMP/loadstate-value" ]]; then cat "$TMP/loadstate-value"
      elif [[ "$unit_found" == "true" ]]; then echo loaded; else echo not-found; fi
      exit 0
    fi
    echo "$mainpid" ;;
  start|stop|restart|disable|enable|daemon-reload) echo "\$*" >> "$TMP/systemctl-calls"; exit 0 ;;
  *) exit 0 ;;
esac
EOF
    chmod +x "$TMP/bin/systemctl"
}

# `pgrep` stub: $1 controls whether a freenet process is "running" on the box.
#
# FAITHFUL to `pgrep -f`: it applies the caller's regex (ERE, last argument)
# against a REALISTIC freenet gateway command line, so a broken production
# pattern (e.g. a literal `\|` that matches nothing) makes this stub return no
# match — the test then catches it instead of masking it. Emits PID 4242 only
# when "running" AND the pattern matches the fake cmdline; exits 1 otherwise
# (matching real pgrep's no-match exit).
write_pgrep() {
    local running="$1"
    # "multi" mode emits TWO matching PIDs (4241 a sibling, 4242 this unit) to
    # exercise the iterate-all-candidates path; "found" emits one (4242).
    cat > "$TMP/bin/pgrep" <<EOF
#!/bin/bash
running="$running"
# A representative running freenet gateway command line.
cmdline="/usr/local/bin/freenet network --is-gateway --skip-load-from-network"
# The regex pgrep -f matches against is the LAST argument.
pat="\${@: -1}"
if [[ "\$running" == "multi" ]] && printf '%s' "\$cmdline" | grep -Eq "\$pat"; then
    echo 4241
    echo 4242
    exit 0
fi
if [[ "\$running" == "found" ]] && printf '%s' "\$cmdline" | grep -Eq "\$pat"; then
    echo 4242
    exit 0
fi
exit 1
EOF
    chmod +x "$TMP/bin/pgrep"
}

run_deploy() {
    # Capture combined output to $TMP/last-output so assertions can inspect
    # WHICH path was taken (not just the exit code), then echo the exit code.
    bash "$DEPLOY_SH" \
        --binary "$TMP/source-binary" \
        --service freenet-gateway \
        --install-path "$TMP/install/freenet" \
        >"$TMP/last-output" 2>&1
    echo $?
}

# ── active + correct binary + matching version → success (exit 0) ────
write_systemctl 0 true 4242   # active, unit found, MainPID 4242
write_pgrep found
rc=$(run_deploy)
if [[ "$rc" == "0" ]]; then
    pass "verify_service: active + running process + version match → exit 0"
else
    fail "verify_service: healthy deploy should exit 0 (got $rc)"
fi

# ── service NOT active → failure (exit 1) — THE incident class ────────
write_systemctl 3 true 4242   # is-active exits non-zero
write_pgrep found
rc=$(run_deploy)
if [[ "$rc" != "0" ]]; then
    pass "verify_service: dead service → non-zero exit (#4492)"
else
    fail "verify_service: dead service must NOT exit 0 (got $rc)"
fi

# ── systemd unit file not found → failure (exit 1) ───────────────────
write_systemctl 0 false 4242  # active reported, but no unit file listed
write_pgrep found
rc=$(run_deploy)
if [[ "$rc" != "0" ]]; then
    pass "verify_service: unit file not found → non-zero exit"
else
    fail "verify_service: missing unit must NOT exit 0 (got $rc)"
fi

# ── unit check survives SIGPIPE-style systemctl and one transient failure ──
# v0.2.172 rollout: `systemctl list-unit-files | grep -q` under pipefail reported a
# present unit as missing. The stub's list-unit-files dies of SIGPIPE; a
# single-query LoadState check is unaffected.
export UNIT_CHECK_RETRY_SLEEP=0
rm -f "$TMP/loadstate-calls" "$TMP/loadstate-fail-first"
write_systemctl 0 true 4242
write_pgrep found
rc=$(run_deploy)
if [[ "$rc" == "0" ]]; then
    pass "unit check: systemctl list-unit-files dying of SIGPIPE does not hide a present unit"
else
    fail "unit check: SIGPIPE-prone list-unit-files must not cause a false 'unit not found' (got $rc)"
fi

rm -f "$TMP/loadstate-calls"; echo 1 > "$TMP/loadstate-fail-first"
write_systemctl 0 true 4242
rc=$(run_deploy)
if [[ "$rc" == "0" ]]; then
    pass "unit check: one transient systemctl failure is retried, deploy exits 0"
else
    fail "unit check: a single transient systemctl failure must be retried (got $rc)"
fi

# Persistent failure = UNKNOWN: bounded retries (3 calls from start_service, 3
# more from verify_service, which the deploy now reaches because start_service no
# longer aborts), logs systemctl's stderr, and must NOT claim the unit file is
# missing. verify_service's own "cannot determine" branch must be what fails it.
rm -f "$TMP/loadstate-calls"; echo 99 > "$TMP/loadstate-fail-first"
write_systemctl 0 true 4242
rc=$(run_deploy)
if [[ "$rc" != "0" ]] && grep -q "Failed to connect to bus: transient" "$TMP/last-output" \
    && [[ "$(cat "$TMP/loadstate-calls")" == "6" ]] && ! grep -q "unit file not found" "$TMP/last-output" \
    && grep -q "State of freenet-gateway unknown" "$TMP/last-output" \
    && grep -q "Cannot determine the state of freenet-gateway.service" "$TMP/last-output"; then
    pass "unit check: persistent failure = unknown: bounded tries, start_service and verify_service both fail it, never 'not found'"
else
    fail "unit check: persistent failure must be bounded (3+3 calls), reach verify_service, logged, non-zero and not 'not found' (rc=$rc calls=$(cat "$TMP/loadstate-calls" 2>/dev/null))"
fi
rm -f "$TMP/loadstate-fail-first"

# UNIT_CHECK_RETRIES=0 still makes one attempt.
rm -f "$TMP/loadstate-calls"; echo 99 > "$TMP/loadstate-fail-first"
rc=$(UNIT_CHECK_RETRIES=0 run_deploy)
if [[ "$rc" != "0" && "$(cat "$TMP/loadstate-calls")" == "2" ]]; then
    pass "unit check: UNIT_CHECK_RETRIES=0 makes exactly one attempt per check"
else
    fail "unit check: UNIT_CHECK_RETRIES=0 should make one attempt (rc=$rc calls=$(cat "$TMP/loadstate-calls" 2>/dev/null))"
fi
rm -f "$TMP/loadstate-fail-first"

# stderr noise next to a successful exit must not be mistaken for a bad state.
rm -f "$TMP/loadstate-calls"; echo "Warning: unit file changed on disk, run daemon-reload" > "$TMP/loadstate-stderr"
rc=$(run_deploy)
if [[ "$rc" == "0" && "$(cat "$TMP/loadstate-calls")" == "2" ]]; then
    pass "unit check: stderr noise with exit 0 still reads as loaded (no retries)"
else
    fail "unit check: stderr noise must not turn 'loaded' into a failure (rc=$rc calls=$(cat "$TMP/loadstate-calls" 2>/dev/null))"
fi
rm -f "$TMP/loadstate-stderr"

# not-found is definitive: no retry (one call from start_service, one from
# verify_service), and it keeps its own message.
rm -f "$TMP/loadstate-calls"
write_systemctl 0 false 4242
rc=$(run_deploy)
if [[ "$rc" != "0" && "$(cat "$TMP/loadstate-calls")" == "2" ]] && grep -q "unit file not found" "$TMP/last-output"; then
    pass "unit check: not-found is not retried and keeps the 'not found' message"
else
    fail "unit check: not-found must return at once (rc=$rc calls=$(cat "$TMP/loadstate-calls" 2>/dev/null))"
fi

# masked / bad-setting / error: the unit exists but is unusable. Each check
# returns at once (one call from start_service, one from verify_service, whose
# "cannot determine" branch is what fails the deploy) with an accurate message.
for st in masked bad-setting error; do
    rm -f "$TMP/loadstate-calls"; echo "$st" > "$TMP/loadstate-value"
    write_systemctl 0 true 4242
    rc=$(run_deploy)
    if [[ "$rc" != "0" && "$(cat "$TMP/loadstate-calls")" == "2" ]] \
        && grep -q "LoadState=$st" "$TMP/last-output" && ! grep -q "unit file not found" "$TMP/last-output" \
        && grep -q "Cannot determine the state of freenet-gateway.service: LoadState=$st" "$TMP/last-output" \
        && grep -q "left STOPPED" "$TMP/last-output"; then
        pass "unit check: LoadState=$st returns at once with an accurate message"
    else
        fail "unit check: LoadState=$st must fail at once, not as 'not found' (rc=$rc calls=$(cat "$TMP/loadstate-calls" 2>/dev/null))"
    fi
done
rm -f "$TMP/loadstate-calls" "$TMP/loadstate-value"
write_systemctl 0 true 4242

# UNKNOWN (rc 3, a transient systemctl failure): the unit almost certainly
# exists, so start_service must still re-enable it (it was enabled before the
# stop) and attempt the start. Only a failed start would count as a failure here.
rm -f "$TMP/systemctl-calls" "$TMP/loadstate-calls"; echo 99 > "$TMP/loadstate-fail-first"
touch "$TMP/is-enabled-yes"
write_systemctl 0 true 4242
rc=$(run_deploy)
if grep -q "^enable freenet-gateway.service" "$TMP/systemctl-calls" \
    && grep -q "^start freenet-gateway.service" "$TMP/systemctl-calls" \
    && grep -q "attempting to start it anyway" "$TMP/last-output"; then
    pass "start_service: UNKNOWN unit state still re-enables and starts the unit"
else
    fail "start_service: an UNKNOWN unit state must still re-enable and attempt the start (rc=$rc)"
fi
rm -f "$TMP/loadstate-fail-first" "$TMP/is-enabled-yes" "$TMP/loadstate-calls"
write_systemctl 0 true 4242

# --all-instances: a unit that cannot be started (masked gateway) must NOT abort
# the loop. The peers after it must still be started, and the run must fail.
# Dry run, so nothing is really stopped or verified.
rm -f "$TMP/systemctl-calls"; echo masked > "$TMP/loadstate-value-freenet-gateway.service"
write_systemctl 0 true 4242
bash "$DEPLOY_SH" --binary "$TMP/source-binary" --service freenet-gateway \
    --install-path "$TMP/install/freenet" --all-instances --dry-run >"$TMP/last-output" 2>&1
rc=$?
if [[ "$rc" != "0" ]] && grep -q "Cannot start freenet-gateway" "$TMP/last-output" \
    && grep -q "Starting systemd service (freenet-peer-01)... \[DRY RUN\]" "$TMP/last-output" \
    && grep -q "Starting systemd service (freenet-peer-10)... \[DRY RUN\]" "$TMP/last-output"; then
    pass "start_service: an unusable unit does not abort --all-instances; later units still start and the run fails"
else
    fail "start_service: an unusable unit must be recorded, later units still started, run non-zero (rc=$rc)"
fi
rm -f "$TMP/loadstate-value-freenet-gateway.service"

# The cgroup read must be captured before grep, not piped: a producer that
# writes the matching line and then dies of SIGPIPE must still attribute the
# freenet child to this unit (the pipe form reads 141 as "not this unit").
write_systemctl 0 true 0      # active, MainPID 0 (wrapper ExecStart)
write_pgrep found
echo "0::/system.slice/freenet-gateway.service" > "$TMP/cgroup-content"
touch "$TMP/cgroup-sigpipe"
rc=$(run_deploy)
if [[ "$rc" == "0" ]]; then
    pass "verify_service: cgroup read dying of SIGPIPE still attributes the child to this unit (captured, not piped)"
else
    fail "verify_service: cgroup capture must survive a SIGPIPE-prone producer (got $rc)"
fi
rm -f "$TMP/cgroup-sigpipe"
write_systemctl 0 true 4242
write_pgrep found

# unit_is_loaded is duplicated in deploy-local-gateway.sh and gateway-auto-update.sh
# (each is installed alone into /usr/local/bin, so neither can source a shared
# file). Pin the two bodies identical so a fix to one cannot drift from the other.
extract_unit_fn() { awk '/^unit_is_loaded\(\) \{/,/^}/' "$1"; }
a_fn=$(extract_unit_fn "$DEPLOY_SH"); b_fn=$(extract_unit_fn "$SCRIPT_DIR/../gateway-auto-update.sh")
if [[ -n "$a_fn" && "$a_fn" == "$b_fn" ]]; then
    pass "unit_is_loaded: identical in deploy-local-gateway.sh and gateway-auto-update.sh"
else
    fail "unit_is_loaded: the two copies have drifted (or one is missing); keep them identical"
fi

# ── active but no running freenet process → failure (exit 1) ─────────
# active (exited) / oneshot misconfig: the unit reads active but there is no
# live process to confirm the new binary. Must fail, not bless.
write_systemctl 0 true 0      # active, unit found, MainPID 0
write_pgrep notfound          # pgrep finds nothing either
rc=$(run_deploy)
if [[ "$rc" != "0" ]]; then
    pass "verify_service: active-but-no-process → non-zero exit"
else
    fail "verify_service: active-but-no-process must NOT exit 0 (got $rc)"
fi
# It must reach the GRACEFUL active-but-no-process branch, not abort via set -e
# on the pgrep-not-found command substitution (which would also exit non-zero,
# but at the wrong place, skipping the retry). Assert the branch's message.
if grep -q "no running freenet process could be found" "$TMP/last-output"; then
    pass "verify_service: active-but-no-process reaches graceful branch (no set -e abort on pgrep)"
else
    fail "verify_service: active-but-no-process did not reach its graceful branch (likely set -e abort)"
fi

# ── active-but-no-process for THIS unit, but ANOTHER freenet process is
#    alive → still failure. Pins the MainPID-first + cgroup-attribution: a live
#    process from a DIFFERENT instance (its cgroup names another unit) must NOT
#    bless this unit's empty MainPID.
write_systemctl 0 true 0      # THIS unit: active, MainPID 0 (no process)
write_pgrep found             # a global pgrep WOULD find some freenet process
# ...but that process belongs to a different unit's cgroup.
echo "0::/system.slice/freenet-gateway-hector.service" > "$TMP/cgroup-content"
rc=$(run_deploy)
if [[ "$rc" != "0" ]]; then
    pass "verify_service: MainPID 0 + foreign-cgroup freenet process → non-zero exit (no cross-unit bless)"
else
    fail "verify_service: a foreign-cgroup freenet process must NOT bless this unit's empty MainPID (got $rc)"
fi
# Restore the default (this-unit) cgroup for any later cases.
echo "0::/system.slice/freenet-gateway.service" > "$TMP/cgroup-content"

# ── MainPID 0 (wrapper ExecStart) but pgrep finds the unit's OWN freenet
#    child (cgroup matches) → success. Pins that the cgroup-attributed
#    fallback still blesses a legitimately-running wrapper-launched gateway.
write_systemctl 0 true 0      # active, MainPID 0 (wrapper points MainPID at shell)
write_pgrep found             # freenet child found by command line
echo "0::/system.slice/freenet-gateway.service" > "$TMP/cgroup-content"  # belongs to this unit
rc=$(run_deploy)
if [[ "$rc" == "0" ]]; then
    pass "verify_service: MainPID 0 + this-unit-cgroup freenet child → exit 0 (wrapper ExecStart still verifies)"
else
    fail "verify_service: a this-unit freenet child should verify even when MainPID is 0 (got $rc)"
fi

# ── MainPID 0, TWO pgrep matches: the first (4241) is a sibling, the second
#    (4242) belongs to this unit → must iterate past the sibling and verify.
#    Pins the iterate-all-candidates behaviour (not just the first pgrep hit).
write_systemctl 0 true 0      # active, MainPID 0
write_pgrep multi             # pgrep returns 4241 then 4242
echo "0::/system.slice/freenet-gateway-hector.service" > "$TMP/cgroup-4241"  # sibling
echo "0::/system.slice/freenet-gateway.service"        > "$TMP/cgroup-4242"  # this unit
echo "0::/system.slice/freenet-gateway.service" > "$TMP/cgroup-content"      # default fallback
rc=$(run_deploy)
if [[ "$rc" == "0" ]]; then
    pass "verify_service: iterates past a sibling pgrep match to this unit's process → exit 0"
else
    fail "verify_service: should iterate past the first (sibling) pgrep match to this unit's (got $rc)"
fi
rm -f "$TMP/cgroup-4241" "$TMP/cgroup-4242"

# ── binary_holders: the staggered companion must not block the swap (#6336) ──
# The script cannot be sourced (it runs main), so lift the helper block out of it.
HELPERS="$(sed -n '/^STAGGERED_UNITS=/,/^wait_for_binary_release()/p' "$DEPLOY_SH" | sed '$d')"
if [[ -z "$HELPERS" ]]; then
    fail "binary_holders: could not extract helper block from $DEPLOY_SH"
else
    holders=$(
        INSTALL_PATH=/fake/freenet
        # pid 1001 is in the companion's cgroup, 1002 in the primary's.
        sudo() {
            case "$1" in
                lsof) printf '%s\n' 1001 1002 ;;
                grep) [[ "${@: -1}" == "/proc/1001/cgroup" ]] ;;
            esac
        }
        eval "$HELPERS"
        binary_holders
    )
    if [[ "$holders" == "1002" ]]; then
        pass "binary_holders: drops the companion's pid, keeps the primary's"
    else
        fail "binary_holders: expected only 1002, got '$holders'"
    fi
fi

# ── result ────────────────────────────────────────────────────────────
if (( FAILURES > 0 )); then
    echo "$FAILURES deploy-local-gateway.sh test(s) failed" >&2
    exit 1
fi
echo "All deploy-local-gateway.sh tests passed."
