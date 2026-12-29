#!/bin/sh
# Smoke tests for the service-supervision decision logic in scripts/install.sh.
#
# install.sh now sets up a SUPERVISED service by default (issue #4073) so new
# nodes auto-update with no user action. On Linux it prefers a system service
# when it can elevate (root or sudo) and otherwise installs a user service
# (with lingering). This test exercises that decision in isolation.
#
# It sources install.sh with FREENET_INSTALL_SH_LIB=1 (which suppresses the
# `main` call) and then redefines the small environment-probe helpers
# (is_root, sudo_noninteractive_ok, has_cmd, has_system_unit, has_user_unit)
# to simulate each scenario without needing real root/sudo. This is why those
# probes are factored out as overridable functions in install.sh.
#
# Usage: scripts/test-install-sh.sh
# Exit codes: 0 = all green, 1 = at least one failure.

set -u

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
INSTALL="${SCRIPT_DIR}/install.sh"

if [ ! -f "$INSTALL" ]; then
    echo "missing: $INSTALL" >&2
    exit 2
fi

fails=0
pass() { printf 'PASS  %s\n' "$1"; }
fail() {
    printf 'FAIL  %s - %s\n' "$1" "$2" >&2
    fails=$((fails + 1))
}

check_eq() {
    # $1: test name, $2: expected, $3: actual
    if [ "$2" = "$3" ]; then
        pass "$1"
    else
        fail "$1" "expected '$2', got '$3'"
    fi
}

# This may itself run under sudo or doas; the tests that need these set them.
unset SUDO_USER DOAS_USER

# Scratch space of this run alone: two runs at once must not share a path.
TEST_TMP=$(mktemp -d) || exit 2
trap 'rm -rf "$TEST_TMP"' EXIT

# Call the pure decide function:
#   decide AM_ROOT CAN_ELEVATE [INSTALL_DIR] [SELINUX]
# SELINUX defaults to 0 — the overwhelmingly common case, and the one whose
# behaviour must be unchanged by #4924.
decide() {
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
        . "$INSTALL"
        decide_linux_service_mode "$1" "$2" "$3" "$4"
    ' _ "$1" "$2" "${3:-/usr/local/bin}" "${4:-0}"
}

# Call decide with a custom HOME so ${HOME:-} matching can be exercised.
#   $1: am_root, $2: can_elevate, $3: install_dir, $4: HOME override,
#   $5: selinux ("1"/"0", default 1 — these cases exist to exercise the
#       user-local routing, which only applies under SELinux)
decide_with_home() {
    HOME="$4" FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
        export HOME
        . "$INSTALL"
        decide_linux_service_mode "$1" "$2" "$3" "$4"
    ' _ "$1" "$2" "$3" "${5:-1}"
}

# Call resolve_service_action with a snippet of helper overrides applied first.
#   $1: override snippet (shell code), $2: interactive flag ("1"/"0"),
#   $3: install_dir (optional, defaults to /usr/local/bin)
# `selinux_active` is stubbed to false first, so the default is the non-SELinux
# machine; a snippet that wants the other case overrides it after.
resolve_with() {
    overrides=$1
    inter=$2
    install_dir=${3:-/usr/local/bin}
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
        . "$INSTALL"
        selinux_active() { return 1; }
        '"$overrides"'
        resolve_service_action "$1" "'"$install_dir"'"
    ' _ "$inter"
}

# ── decide_linux_service_mode: pure system-vs-user policy ──────────────────

check_eq "decide: root + elevate + system dir -> system"      "system" "$(decide 1 1 /usr/local/bin)"
check_eq "decide: root, no-elevate + system dir -> system"    "system" "$(decide 1 0 /usr/local/bin)"
check_eq "decide: non-root + elevate + system dir -> system"  "system" "$(decide 0 1 /usr/local/bin)"
check_eq "decide: non-root, no-elevate + system dir -> user"  "user"   "$(decide 0 0 /usr/local/bin)"

# ON SELINUX, a NON-ROOT install into a user-local directory (e.g. ~/.local/bin)
# uses a user service to avoid init_t denials (#4924).
check_eq "decide: selinux + non-root + elevate + ~/.local/bin -> user"  "user"   "$(decide 0 1 /home/alice/.local/bin 1)"
check_eq "decide: selinux + non-root, no-elevate + ~/.local/bin -> user" "user"  "$(decide 0 0 /home/alice/.local/bin 1)"
check_eq "decide: selinux + non-root + elevate + ~/projects -> user"    "user"   "$(decide_with_home 0 1 /home/alice/projects /home/alice 1)"

# ROOT MUST NEVER ROUTE HERE, even on SELinux with a user-local-looking path.
# `curl | sudo sh` resets HOME to /root, so install_dir becomes /root/.local/bin
# and matches the */.local/* arm. setup_service's user branch has none of the
# four root guards the system branch has, and install_user_service has none
# either, so this would either fail obscurely for uid 0 or install a root-owned
# user service running the node as root out of /root.
check_eq "decide: selinux + ROOT + /root/.local/bin -> system"         "system" "$(decide 1 1 /root/.local/bin 1)"
check_eq "decide: selinux + ROOT + elevate + ~/.local/bin -> system"   "system" "$(decide 1 1 /home/alice/.local/bin 1)"
check_eq "decide: selinux + ROOT + ~/projects -> system"               "system" "$(decide_with_home 1 1 /home/alice/projects /home/alice 1)"

# OFF SELinux the routing must be exactly what it was before #4924. These are
# the regression cases for the scope concern: $install_dir defaults to
# $HOME/.local/bin for everyone, so an ungated rule would have flipped every
# ordinary Linux install to a user service and quietly cost it start-at-boot.
check_eq "decide: no selinux + root + elevate + ~/.local/bin -> system"     "system" "$(decide 1 1 /home/alice/.local/bin 0)"
check_eq "decide: no selinux + non-root + elevate + ~/.local/bin -> system" "system" "$(decide 0 1 /home/alice/.local/bin 0)"
check_eq "decide: no selinux + root + elevate + ~/projects -> system"       "system" \
    "$(decide_with_home 1 1 /home/alice/projects /home/alice 0)"
# ...and a user with no elevation still gets a user service off SELinux.
check_eq "decide: no selinux + non-root + no-elevate + ~/.local/bin -> user" "user"  "$(decide 0 0 /home/alice/.local/bin 0)"

# Path must require a separator after $HOME: /home/aliceproject should NOT
# match $HOME=/home/alice (prefix-only match bug, fixed with "${HOME}/"*).
check_eq "decide: selinux + /home/aliceproject/bin with HOME=/home/alice -> system" "system" \
    "$(decide_with_home 0 1 /home/aliceproject/bin /home/alice 1)"
check_eq "decide: selinux + /home/alice/project with HOME=/home/alice -> user"     "user" \
    "$(decide_with_home 0 1 /home/alice/project /home/alice 1)"

# HOME unset: should NOT match-everything — fall through to elevate logic.
check_eq "decide: selinux + non-root + elevate + /usr/local/bin, HOME unset -> system" "system" \
    "$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
        unset HOME
        . "$INSTALL"
        decide_linux_service_mode "$1" "$2" "$3" "$4"
    ' _ 0 1 /usr/local/bin 1)"

# $4 omitted entirely must mean "no SELinux", not an unbound-variable abort
# under `set -u`. install.sh is hand-mirrored into freenet/web and a previous
# fix was already lost once to a bulk resync, so this defends the default.
check_eq "decide: selinux arg omitted -> treated as no-selinux" "system" \
    "$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
        . "$INSTALL"
        decide_linux_service_mode "$1" "$2" "$3"
    ' _ 0 1 /home/alice/.local/bin)"

# ── restore_install_context: SELinux restorecon integration ────────────────

# When restorecon is available, it must be called on the installed binaries.
# The stub records to a FILE, not to stdout: restore_install_context now
# redirects restorecon's stdout, precisely so a chatty restorecon cannot leak
# into a value some caller captures.
RESTORE_LOG="$TEST_TMP/restorecon-calls"
_check_restore_called() {
    rm -f "$RESTORE_LOG"
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" RESTORE_LOG="$RESTORE_LOG" sh -c '
        . "$INSTALL"
        has_cmd() { case "$1" in restorecon) return 0 ;; *) return 1 ;; esac; }
        restorecon() { echo called > "$RESTORE_LOG"; }
        restore_install_context /tmp/freenet-install
    ' >/dev/null 2>&1
    if [ -f "$RESTORE_LOG" ]; then printf "called"; else printf "not_called"; fi
    rm -f "$RESTORE_LOG"
}
check_eq "restore: has_cmd restorecon -> calls restorecon" "called" "$(_check_restore_called)"

# A relabel refusal must not be silent — it is the one failure this function
# exists to prevent, and the user would otherwise meet it as a bare 203/EXEC.
_check_restore_warns() {
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
        . "$INSTALL"
        has_cmd() { case "$1" in restorecon) return 0 ;; *) return 1 ;; esac; }
        restorecon() { return 1; }
        restore_install_context /tmp/freenet-install
    ' 2>&1 | grep -c "restorecon -v /tmp/freenet-install/freenet"
}
check_eq "restore: restorecon failure is reported, not swallowed" "1" "$(_check_restore_warns)"

# When restorecon is not available, it must NOT be called.
_check_restore_skip() {
    rm -f "$RESTORE_LOG"
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" RESTORE_LOG="$RESTORE_LOG" sh -c '
        . "$INSTALL"
        has_cmd() { return 1; }
        restorecon() { touch "$RESTORE_LOG"; }
        restore_install_context /tmp/freenet-install
    '
    if [ -f "$RESTORE_LOG" ]; then
        printf "called"
    else
        printf "not_called"
    fi
    rm -f "$RESTORE_LOG"
}
check_eq "restore: no restorecon cmd -> skip" "not_called" "$(_check_restore_skip)"

# Verify restorecon receives the correct binary paths.
_check_restore_args() {
    rm -f "$RESTORE_LOG"
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" RESTORE_LOG="$RESTORE_LOG" sh -c '
        . "$INSTALL"
        has_cmd() { case "$1" in restorecon) return 0 ;; *) return 1 ;; esac; }
        restorecon() { printf "%s" "$*" > "$RESTORE_LOG"; }
        restore_install_context /tmp/freenet-install
    ' >/dev/null 2>&1
    cat "$RESTORE_LOG" 2>/dev/null
    rm -f "$RESTORE_LOG"
}
check_eq "restore: restorecon args match install_dir" "-v /tmp/freenet-install/freenet /tmp/freenet-install/fdev" \
    "$(_check_restore_args)"

# ── resolve_service_action: existing-install routing wins ──────────────────

# Even a non-root, no-sudo run must refresh an existing SYSTEM unit (not
# create a duplicate user service).
check_eq "resolve: existing system unit -> system" "system" \
    "$(resolve_with '
        is_root() { return 1; }
        sudo_noninteractive_ok() { return 1; }
        has_cmd() { return 1; }
        has_system_unit() { return 0; }
        has_user_unit() { return 1; }
    ' 0)"

check_eq "resolve: existing user unit -> user" "user" \
    "$(resolve_with '
        is_root() { return 1; }
        sudo_noninteractive_ok() { return 1; }
        has_cmd() { return 1; }
        has_system_unit() { return 1; }
        has_user_unit() { return 0; }
    ' 0)"

# ── other_system_unit: a unit outside /etc/systemd/system ──────────────────

OTHER_UNIT="$TEST_TMP/packaged-freenet.service"
printf '[Service]\nUser=freenet\nExecStart=/usr/bin/freenet network\n' > "$OTHER_UNIT"
other_unit_with() {
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" OTHER_UNIT="$OTHER_UNIT" sh -eu -c '
        . "$INSTALL"
        eval "$1"
        other_system_unit || echo "failed: $?"
    ' _ "$1" 2>&1
}
# shellcheck disable=SC2016
SHOW_UNIT='has_cmd() { [ "$1" = systemctl ]; }
    systemctl() { [ "$*" = "show -p FragmentPath freenet" ] && echo "FragmentPath=$FRAGMENT"; }'
check_eq "other_system_unit: echoes the file systemd loads" "$OTHER_UNIT" \
    "$(other_unit_with "$SHOW_UNIT; FRAGMENT=\$OTHER_UNIT")"
check_eq "other_system_unit: empty when systemd knows no unit" "" \
    "$(other_unit_with "$SHOW_UNIT; FRAGMENT=")"
# Masked: systemd names the link or the empty file itself.
ln -s /dev/null "$TEST_TMP/masked-link.service"
: > "$TEST_TMP/masked-empty.service"
for masked in masked-link masked-empty; do
    check_eq "other_system_unit: empty for a masked unit ($masked)" "" \
        "$(other_unit_with "$SHOW_UNIT; FRAGMENT='$TEST_TMP/$masked.service'")"
done
check_eq "other_system_unit: empty when systemctl fails" "" \
    "$(other_unit_with 'has_cmd() { return 0; }; systemctl() { return 1; }')"
# shellcheck disable=SC2016
check_eq "other_system_unit: empty without systemctl" "" \
    "$(other_unit_with 'has_cmd() { return 1; }; systemctl() { echo "FragmentPath=$OTHER_UNIT"; }')"

# Neither overridden nor given a second service beside it, however much access
# this run has. An /etc unit or an existing user unit is still refreshed.
for resolve_case in 'keep|1|1|0' 'keep|1|1|1' 'system|0|1|0' 'user|1|0|0'; do
    IFS='|' read -r want sys_rc user_rc sudo_rc <<EOF
$resolve_case
EOF
    check_eq "resolve: packaged unit (/etc unit: $sys_rc, user unit: $user_rc, sudo: $sudo_rc; 0 = yes) -> $want" "$want" \
        "$(resolve_with "
            is_root() { return 1; }
            sudo_noninteractive_ok() { return $sudo_rc; }
            has_cmd() { return 1; }
            has_system_unit() { return $sys_rc; }
            has_user_unit() { return $user_rc; }
            other_system_unit() { echo /usr/lib/systemd/system/freenet.service; }
        " 0 /usr/local/bin)"
done

# ── resolve_service_action: fresh install, elevation detection ─────────────

check_eq "resolve: fresh + root + system dir -> system" "system" \
    "$(resolve_with '
        is_root() { return 0; }
        sudo_noninteractive_ok() { return 1; }
        has_cmd() { return 1; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
    ' 0 /usr/local/bin)"

check_eq "resolve: fresh + passwordless sudo + system dir -> system" "system" \
    "$(resolve_with '
        is_root() { return 1; }
        sudo_noninteractive_ok() { return 0; }
        has_cmd() { return 1; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
    ' 0 /usr/local/bin)"

# Non-interactive, no root, no passwordless sudo -> user (safe supervised
# fallback rather than leaving the node unsupervised).
check_eq "resolve: fresh + non-root + no sudo + non-interactive -> user" "user" \
    "$(resolve_with '
        is_root() { return 1; }
        sudo_noninteractive_ok() { return 1; }
        has_cmd() { return 1; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
    ' 0 /usr/local/bin)"

# Interactive but sudo not installed -> user.
check_eq "resolve: fresh + interactive + no sudo cmd -> user" "user" \
    "$(resolve_with '
        is_root() { return 1; }
        sudo_noninteractive_ok() { return 1; }
        has_cmd() { return 1; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
    ' 1 /usr/local/bin)"

# Interactive, sudo present but needs a password -> system (we can prompt).
# SC2016: the `$1` below is intentionally literal — it is the argument of the
# overriding has_cmd inside the sourced subshell, not a variable to expand here.
# shellcheck disable=SC2016
check_eq "resolve: fresh + interactive + sudo present + system dir -> system" "system" \
    "$(resolve_with '
        is_root() { return 1; }
        sudo_noninteractive_ok() { return 1; }
        has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
    ' 1 /usr/local/bin)"

# ── resolve_service_action: user-local directory prefers user service ──────

# On SELinux, even with elevation available, a user-local install dir uses a
# user service to avoid init_t denials (#4924).
check_eq "resolve: selinux + fresh + non-root + sudo + ~/.local/bin -> user" "user" \
    "$(resolve_with '
        is_root() { return 1; }
        sudo_noninteractive_ok() { return 0; }
        has_cmd() { return 1; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
        selinux_active() { return 0; }
    ' 0 /home/alice/.local/bin)"

# End-to-end companion to the decide-level root guard: `curl | sudo sh` on an
# SELinux box must still take the system branch and its root guards.
check_eq "resolve: selinux + fresh + ROOT + /root/.local/bin -> system" "system" \
    "$(resolve_with '
        is_root() { return 0; }
        sudo_noninteractive_ok() { return 1; }
        has_cmd() { return 1; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
        selinux_active() { return 0; }
    ' 0 /root/.local/bin)"

# Off SELinux the same install goes to a system service, as it always did.
# This is the end-to-end companion to the decide-level regression cases above:
# it pins that resolve_service_action really does consult selinux_active,
# rather than the gating being bypassed somewhere on the way through.
check_eq "resolve: no selinux + fresh + root + ~/.local/bin -> system" "system" \
    "$(resolve_with '
        is_root() { return 0; }
        sudo_noninteractive_ok() { return 1; }
        has_cmd() { return 1; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
    ' 0 /home/alice/.local/bin)"

# An existing system unit still wins over the SELinux user-local rule: a re-run
# must refresh what is already installed rather than silently create the other
# kind and leave two.
check_eq "resolve: selinux + existing system unit + ~/.local/bin -> system" "system" \
    "$(resolve_with '
        is_root() { return 0; }
        sudo_noninteractive_ok() { return 1; }
        has_cmd() { return 1; }
        has_system_unit() { return 0; }
        has_user_unit() { return 1; }
        selinux_active() { return 0; }
    ' 0 /home/alice/.local/bin)"

# ── should_refresh_system_unit: same-user refresh guard ────────────────────

# Pure helper: only refresh an existing system unit when the unit's current
# user matches the user the refresh would run as (else the refresh silently
# re-points the service to a different account).
refresh_decision() {
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
        . "$INSTALL"
        should_refresh_system_unit "$1" "$2"
    ' _ "$1" "$2"
}

check_eq "refresh: same user -> refresh"      "refresh" "$(refresh_decision alice alice)"
check_eq "refresh: different user -> skip"    "skip"    "$(refresh_decision alice bob)"
check_eq "refresh: empty existing -> refresh" "refresh" "$(refresh_decision '' bob)"

# ── sourcing the lib must not perform an install ───────────────────────────
#
# With FREENET_INSTALL_SH_LIB=1, sourcing install.sh must define functions but
# never run main() (which would try to download). We assert that sourcing is
# quick and silent rather than attempting any network work.
src_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; echo SOURCED_OK' 2>&1)
check_eq "sourcing lib does not run main" "SOURCED_OK" "$src_out"

# ── checksum & signature verification tests ────────────────────────────────

REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
UPDATE_RS="${REPO_ROOT}/crates/core/src/bin/commands/update.rs"
DOCKER_KEY_DER="${REPO_ROOT}/docker/freenet-node/release-signing-key.der"
INSTALL_PS1="${SCRIPT_DIR}/install.ps1"
GATEWAY_UPDATE_SH="${SCRIPT_DIR}/gateway-auto-update.sh"
CROSS_COMPILE_YML="${REPO_ROOT}/.github/workflows/cross-compile.yml"

# Helper: run a snippet with install.sh sourced; returns exit status, prints nothing.
run_lib_status() {
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
        . "$INSTALL"
        eval "$1"
    ' _ "$1" >/dev/null 2>&1
    printf '%s' "$?"
}

# Helper: run a snippet with install.sh sourced; prints combined stdout+stderr.
run_lib_output() {
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
        . "$INSTALL"
        eval "$1"
    ' _ "$1" 2>&1 || true
}

# ── get_expected_checksum ──────────────────────────────────────────────────

HASH_A="0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
HASH_B="FEDCBA9876543210FEDCBA9876543210FEDCBA9876543210FEDCBA9876543210"
HASH_B_LOWER="fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
HASH_C="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

SUMS_GOOD="$TEST_TMP/sums-good.txt"
cat > "$SUMS_GOOD" <<EOF
${HASH_A}  freenet-x86_64-unknown-linux-musl.tar.gz
${HASH_C}  freenet-x86_64-unknown-linux-musl.tar.gz.sig
${HASH_B}  *fdev-x86_64-unknown-linux-musl.tar.gz
EOF

got_hash=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SUMS="$SUMS_GOOD" sh -c '
    . "$INSTALL"
    get_expected_checksum "$SUMS" "freenet-x86_64-unknown-linux-musl.tar.gz"
')
check_eq "checksum parse: exact match ignores .sig sibling" "$HASH_A" "$got_hash"

got_star=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SUMS="$SUMS_GOOD" sh -c '
    . "$INSTALL"
    get_expected_checksum "$SUMS" "fdev-x86_64-unknown-linux-musl.tar.gz"
')
check_eq "checksum parse: strips leading '*' and lowercases hex" "$HASH_B_LOWER" "$got_star"

SUMS_CRLF="$TEST_TMP/sums-crlf.txt"
printf '%s  freenet-x86_64-unknown-linux-musl.tar.gz\r\n' "$HASH_A" > "$SUMS_CRLF"
got_crlf=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SUMS="$SUMS_CRLF" sh -c '
    . "$INSTALL"
    get_expected_checksum "$SUMS" "freenet-x86_64-unknown-linux-musl.tar.gz"
')
check_eq "checksum parse: handles CRLF line endings" "$HASH_A" "$got_crlf"

check_eq "checksum parse: missing entry fails closed" "1" \
    "$(run_lib_status "get_expected_checksum '$SUMS_GOOD' 'freenet-aarch64-unknown-linux-musl.tar.gz'")"

: > "$TEST_TMP/sums-empty.txt"
check_eq "checksum parse: empty manifest fails closed" "1" \
    "$(run_lib_status "get_expected_checksum '$TEST_TMP/sums-empty.txt' 'freenet-x86_64-unknown-linux-musl.tar.gz'")"

check_eq "checksum parse: missing manifest fails closed" "1" \
    "$(run_lib_status "get_expected_checksum '$TEST_TMP/does-not-exist.txt' 'freenet-x86_64-unknown-linux-musl.tar.gz'")"

SUMS_DUP="$TEST_TMP/sums-dup.txt"
cat > "$SUMS_DUP" <<EOF
${HASH_A}  freenet-x86_64-unknown-linux-musl.tar.gz
${HASH_C}  *freenet-x86_64-unknown-linux-musl.tar.gz
EOF
check_eq "checksum parse: duplicate entries fail closed" "1" \
    "$(run_lib_status "get_expected_checksum '$SUMS_DUP' 'freenet-x86_64-unknown-linux-musl.tar.gz'")"

SUMS_SHORT="$TEST_TMP/sums-short.txt"
printf 'deadbeef  freenet-x86_64-unknown-linux-musl.tar.gz\n' > "$SUMS_SHORT"
check_eq "checksum parse: short hash fails closed" "1" \
    "$(run_lib_status "get_expected_checksum '$SUMS_SHORT' 'freenet-x86_64-unknown-linux-musl.tar.gz'")"

SUMS_BADHEX="$TEST_TMP/sums-badhex.txt"
printf 'zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz  freenet-x86_64-unknown-linux-musl.tar.gz\n' > "$SUMS_BADHEX"
check_eq "checksum parse: non-hex hash fails closed" "1" \
    "$(run_lib_status "get_expected_checksum '$SUMS_BADHEX' 'freenet-x86_64-unknown-linux-musl.tar.gz'")"

check_eq "checksum parse: empty filename fails closed" "1" \
    "$(run_lib_status "get_expected_checksum '$SUMS_GOOD' ''")"

# ── validate_version & verify_extracted_version ────────────────────────────

got_ver=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; validate_version "0.2.170"')
check_eq "validate_version: plain semver passes" "0.2.170" "$got_ver"

got_v_ver=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; validate_version "v0.2.170-rc.1"')
check_eq "validate_version: strips single leading v and accepts prerelease" "0.2.170-rc.1" "$got_v_ver"

check_eq "validate_version: rejects URL path traversal" "1" \
    "$(run_lib_status "validate_version '0.2.100/../../../attacker/repo/releases/download/v1.0.0'")"
check_eq "validate_version: rejects double-v prefix" "1" \
    "$(run_lib_status "validate_version 'vv0.2.170'")"
check_eq "validate_version: rejects empty version" "1" \
    "$(run_lib_status "validate_version ''")"
check_eq "validate_version: rejects whitespace/shell metachars" "1" \
    "$(run_lib_status "validate_version '0.2.170; id'")"
check_eq "validate_version: rejects awk octal backslash escapes" "1" \
    "$(run_lib_status 'validate_version '\''0.2.170\055rc1'\''')"
check_eq "validate_version: rejects backslash-escaped dots" "1" \
    "$(run_lib_status 'validate_version '\''0\0562\056170'\''')"

FAKE_BIN="$TEST_TMP/fake-freenet"
cat > "$FAKE_BIN" <<'EOF'
#!/bin/sh
echo "Freenet version: 0.2.170 (abc1234)"
EOF
chmod +x "$FAKE_BIN"

check_eq "verify_extracted_version: accepts matching binary version" "0" \
    "$(run_lib_status "verify_extracted_version '$FAKE_BIN' '0.2.170'")"
check_eq "verify_extracted_version: accepts build metadata suffix" "0" \
    "$(run_lib_status "verify_extracted_version '$FAKE_BIN' '0.2.170+build1'")"
check_eq "verify_extracted_version: rejects replayed older binary" "1" \
    "$(run_lib_status "verify_extracted_version '$FAKE_BIN' '0.2.171'")"

FAKE_BIN_FAIL="$TEST_TMP/fake-freenet-fail"
cat > "$FAKE_BIN_FAIL" <<'EOF'
#!/bin/sh
echo "Freenet version: 0.2.170 (abc1234)"
exit 1
EOF
chmod +x "$FAKE_BIN_FAIL"
check_eq "verify_extracted_version: rejects binary exiting non-zero" "1" \
    "$(run_lib_status "verify_extracted_version '$FAKE_BIN_FAIL' '0.2.170'")"

FAKE_BIN_GARBAGE="$TEST_TMP/fake-freenet-garbage"
cat > "$FAKE_BIN_GARBAGE" <<'EOF'
#!/bin/sh
echo "not a version"
EOF
chmod +x "$FAKE_BIN_GARBAGE"
check_eq "verify_extracted_version: rejects unparseable --version output" "1" \
    "$(run_lib_status "verify_extracted_version '$FAKE_BIN_GARBAGE' '0.2.170'")"

# ── verify_checksum ────────────────────────────────────────────────────────

SAMPLE_FILE="$TEST_TMP/sample-payload.bin"
printf 'freenet-install-checksum-test-payload\n' > "$SAMPLE_FILE"
if command -v sha256sum >/dev/null 2>&1; then
    SAMPLE_SHA256=$(sha256sum "$SAMPLE_FILE" | LC_ALL=C awk '{print tolower($1)}')
elif command -v shasum >/dev/null 2>&1; then
    SAMPLE_SHA256=$(shasum -a 256 "$SAMPLE_FILE" | LC_ALL=C awk '{print tolower($1)}')
elif command -v openssl >/dev/null 2>&1; then
    SAMPLE_SHA256=$(openssl dgst -sha256 "$SAMPLE_FILE" | LC_ALL=C awk '{print tolower($NF)}')
else
    SAMPLE_SHA256=""
fi
check_eq "test fixture: computed 64-char SHA256 portably" "64" "${#SAMPLE_SHA256}"
SAMPLE_SHA256_UPPER=$(printf '%s' "$SAMPLE_SHA256" | LC_ALL=C tr 'abcdef' 'ABCDEF')
WRONG_SHA256="0000000000000000000000000000000000000000000000000000000000000000"

check_eq "verify_checksum: sha256sum accepts matching hash" "0" \
    "$(run_lib_status "verify_checksum '$SAMPLE_FILE' '$SAMPLE_SHA256'")"

check_eq "verify_checksum: sha256sum accepts uppercase expected hash" "0" \
    "$(run_lib_status "verify_checksum '$SAMPLE_FILE' '$SAMPLE_SHA256_UPPER'")"

check_eq "verify_checksum: sha256sum rejects mismatched hash" "1" \
    "$(run_lib_status "verify_checksum '$SAMPLE_FILE' '$WRONG_SHA256'")"

# Exercise shasum fallback path (sha256sum hidden, shasum stubbed to emit uppercase hex)
# shellcheck disable=SC2016
check_eq "verify_checksum: shasum fallback accepts matching hash" "0" \
    "$(run_lib_status "has_cmd() { [ \"\$1\" = shasum ]; }; shasum() { printf '%s  %s\\n' '$SAMPLE_SHA256_UPPER' \"\$3\"; }; verify_checksum '$SAMPLE_FILE' '$SAMPLE_SHA256'")"

# Exercise real openssl dgst -sha256 fallback path (sha256sum and shasum hidden)
# shellcheck disable=SC2016
check_eq "verify_checksum: openssl dgst -sha256 fallback accepts matching hash" "0" \
    "$(run_lib_status "has_cmd() { [ \"\$1\" = openssl ]; }; verify_checksum '$SAMPLE_FILE' '$SAMPLE_SHA256'")"

# shellcheck disable=SC2016
check_eq "verify_checksum: openssl dgst -sha256 fallback rejects mismatch" "1" \
    "$(run_lib_status "has_cmd() { [ \"\$1\" = openssl ]; }; verify_checksum '$SAMPLE_FILE' '$WRONG_SHA256'")"

check_eq "verify_checksum: no hash tool available fails closed" "1" \
    "$(run_lib_status "has_cmd() { return 1; }; verify_checksum '$SAMPLE_FILE' '$SAMPLE_SHA256'")"

check_eq "verify_checksum: empty expected hash fails closed" "1" \
    "$(run_lib_status "verify_checksum '$SAMPLE_FILE' ''")"

# ── is_openssl_v3 ──────────────────────────────────────────────────────────

make_fake_openssl() {
    fake_path=$1
    fake_ver=$2
    cat > "$fake_path" <<EOF
#!/bin/sh
printf '%s\n' '$fake_ver'
EOF
    chmod +x "$fake_path"
}

make_fake_openssl "$TEST_TMP/ossl30" "OpenSSL 3.0.13 30 Jan 2024 (Library: OpenSSL 3.0.13 30 Jan 2024)"
make_fake_openssl "$TEST_TMP/ossl40" "OpenSSL 4.0.0 1 Jan 2026"
make_fake_openssl "$TEST_TMP/ossl11" "OpenSSL 1.1.1w  11 Sep 2023"
make_fake_openssl "$TEST_TMP/libressl" "LibreSSL 3.3.6"

# EL8 / Amazon Linux 2: OpenSSL 1.1.1 as `openssl`, OpenSSL 3 as `openssl3`.
mkdir -p "$TEST_TMP/el8"
make_fake_openssl "$TEST_TMP/el8/openssl" "OpenSSL 1.1.1k  FIPS 25 Mar 2021"
make_fake_openssl "$TEST_TMP/el8/openssl3" "OpenSSL 3.0.7 1 Nov 2022"
# An `openssl3` that reports 1.1.1 is not OpenSSL 3, and nothing else on the
# path provides one (the Homebrew locations do not exist on this host).
mkdir -p "$TEST_TMP/no3"
make_fake_openssl "$TEST_TMP/no3/openssl" "OpenSSL 1.1.1k  FIPS 25 Mar 2021"
make_fake_openssl "$TEST_TMP/no3/openssl3" "OpenSSL 1.1.1k  FIPS 25 Mar 2021"
check_eq "find_openssl_v3: an openssl3 that reports 1.1.1 is not accepted" "1" \
    "$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" NO3="$TEST_TMP/no3" sh -c '. "$INSTALL"; PATH="$NO3"; if find_openssl_v3 >/dev/null; then echo 0; else echo 1; fi')"
check_eq "find_openssl_v3: finds the openssl3 binary beside a 1.1.1 openssl" "openssl3" \
    "$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" EL8="$TEST_TMP/el8" sh -c 'PATH="$EL8:$PATH"; . "$INSTALL"; find_openssl_v3 || true')"

check_eq "is_openssl_v3: accepts OpenSSL 3.0" "0" "$(run_lib_status "is_openssl_v3 '$TEST_TMP/ossl30'")"
check_eq "is_openssl_v3: accepts OpenSSL 4.0" "0" "$(run_lib_status "is_openssl_v3 '$TEST_TMP/ossl40'")"
check_eq "is_openssl_v3: rejects OpenSSL 1.1" "1" "$(run_lib_status "is_openssl_v3 '$TEST_TMP/ossl11'")"
check_eq "is_openssl_v3: rejects LibreSSL 3.x" "1" "$(run_lib_status "is_openssl_v3 '$TEST_TMP/libressl'")"

# ── write_release_pubkey_der matches docker release-signing-key.der ────────

GENERATED_DER="$TEST_TMP/generated-pubkey.der"
check_eq "write_release_pubkey_der: emits 44-byte SPKI DER" "0" \
    "$(run_lib_status "write_release_pubkey_der '$GENERATED_DER' \"\$RELEASE_PUBKEY_HEX\"")"

if cmp -s "$GENERATED_DER" "$DOCKER_KEY_DER"; then
    pass "write_release_pubkey_der: byte-for-byte identical to docker/freenet-node/release-signing-key.der"
else
    fail "write_release_pubkey_der" "generated DER differs from $DOCKER_KEY_DER"
fi

check_eq "write_release_pubkey_der: rejects malformed key" "1" \
    "$(run_lib_status "write_release_pubkey_der '$TEST_TMP/bad.der' 'not-a-valid-key'")"

# Exercise tricky byte values (0x00 NUL, 0x25 '%', 0x5c '\', 0x0a LF, 0xff)
# to ensure octal printf escaping handles any future rotated key safely.
EDGE_KEY_HEX="00255c0aff0102030405060708090a0b0c0d0e0f101112131415161718191a1b"
EDGE_DER="$TEST_TMP/edge-pubkey.der"
check_eq "write_release_pubkey_der: encodes NUL/percent/backslash/LF/0xff bytes" "0" \
    "$(run_lib_status "write_release_pubkey_der '$EDGE_DER' '$EDGE_KEY_HEX'")"
EDGE_GOT_HEX=$(od -An -v -tx1 "$EDGE_DER" | tr -d ' \n')
check_eq "write_release_pubkey_der: edge-byte SPKI DER matches expected hex" \
    "302a300506032b6570032100${EDGE_KEY_HEX}" "$EDGE_GOT_HEX"

# ── verify_manifest_signature (ed25519 end-to-end with OpenSSL >= 3.0) ─────

OSSL=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; find_openssl_v3 || true')
if [ -n "$OSSL" ] \
    && "$OSSL" genpkey -algorithm ed25519 -out "$TEST_TMP/key1.pem" 2>/dev/null \
    && "$OSSL" genpkey -algorithm ed25519 -out "$TEST_TMP/key2.pem" 2>/dev/null; then
    KEY1_HEX=$("$OSSL" pkey -in "$TEST_TMP/key1.pem" -pubout -outform DER | tail -c 32 | od -An -v -tx1 | tr -d ' \n')
    KEY2_HEX=$("$OSSL" pkey -in "$TEST_TMP/key2.pem" -pubout -outform DER | tail -c 32 | od -An -v -tx1 | tr -d ' \n')

    MANIFEST="$TEST_TMP/SHA256SUMS.txt"
    MANIFEST_EMPTY="$TEST_TMP/SHA256SUMS-empty.txt"
    MANIFEST_TAMPERED="$TEST_TMP/SHA256SUMS-tampered.txt"
    SIG_GOOD="$TEST_TMP/SHA256SUMS.txt.sig"
    SIG_SHORT="$TEST_TMP/SHA256SUMS-short.sig"
    SIG_LONG="$TEST_TMP/SHA256SUMS-long.sig"

    printf '%s  freenet-x86_64-unknown-linux-musl.tar.gz\n' "$SAMPLE_SHA256" > "$MANIFEST"
    : > "$MANIFEST_EMPTY"
    printf '%s  freenet-x86_64-unknown-linux-musl.tar.gz!\n' "$SAMPLE_SHA256" > "$MANIFEST_TAMPERED"
    "$OSSL" pkeyutl -sign -inkey "$TEST_TMP/key1.pem" -rawin -in "$MANIFEST" -out "$SIG_GOOD"
    dd if="$SIG_GOOD" of="$SIG_SHORT" bs=1 count=63 2>/dev/null
    { cat "$SIG_GOOD"; printf 'x'; } > "$SIG_LONG"
    # A well-formed 64-byte signature made by a DIFFERENT key.
    SIG_KEY2="$TEST_TMP/SHA256SUMS-key2.sig"
    "$OSSL" pkeyutl -sign -inkey "$TEST_TMP/key2.pem" -rawin -in "$MANIFEST" -out "$SIG_KEY2"

    check_eq "verify_manifest_signature: valid signature passes" "0" \
        "$(run_lib_status "RELEASE_PUBKEY_HEX='$KEY1_HEX'; verify_manifest_signature '$MANIFEST' '$SIG_GOOD'")"

    check_eq "verify_manifest_signature: tampered manifest fails closed" "1" \
        "$(run_lib_status "RELEASE_PUBKEY_HEX='$KEY1_HEX'; verify_manifest_signature '$MANIFEST_TAMPERED' '$SIG_GOOD'")"

    check_eq "verify_manifest_signature: wrong key fails closed" "1" \
        "$(run_lib_status "RELEASE_PUBKEY_HEX='$KEY2_HEX'; verify_manifest_signature '$MANIFEST' '$SIG_GOOD'")"

    check_eq "verify_manifest_signature: 63-byte signature fails closed" "1" \
        "$(run_lib_status "RELEASE_PUBKEY_HEX='$KEY1_HEX'; verify_manifest_signature '$MANIFEST' '$SIG_SHORT'")"

    check_eq "verify_manifest_signature: 65-byte signature fails closed" "1" \
        "$(run_lib_status "RELEASE_PUBKEY_HEX='$KEY1_HEX'; verify_manifest_signature '$MANIFEST' '$SIG_LONG'")"

    # A MISSING raw signature is not a bad one: with OpenSSL 3 and no
    # ssh-keygen verifier it warns that nothing was verified and continues.
    missing_sig_out=$(run_lib_output "RELEASE_PUBKEY_HEX='$KEY1_HEX'; ssh_keygen_supports_verify() { return 1; }; verify_manifest_signature '$MANIFEST' '$TEST_TMP/no-such.sig'; echo RC=\$?")
    case "$missing_sig_out" in
        *"was NOT verified"*"SHA256SUMS.txt.sig is not available"*"RC=0"*)
            pass "verify_manifest_signature: OpenSSL 3 but no .sig and no ssh verifier warns loudly and continues" ;;
        *) fail "verify_manifest_signature: OpenSSL 3 but no .sig and no ssh verifier warns loudly and continues" "output was: $missing_sig_out" ;;
    esac
    # A signature that is there but empty is still a bad one.
    : > "$TEST_TMP/empty.sig"
    check_eq "verify_manifest_signature: an empty .sig is fatal" "1" \
        "$(run_lib_status "RELEASE_PUBKEY_HEX='$KEY1_HEX'; verify_manifest_signature '$MANIFEST' '$TEST_TMP/empty.sig'")"

    check_eq "verify_manifest_signature: missing manifest fails closed" "1" \
        "$(run_lib_status "RELEASE_PUBKEY_HEX='$KEY1_HEX'; verify_manifest_signature '$TEST_TMP/no-such.txt' '$SIG_GOOD'")"

    check_eq "verify_manifest_signature: empty 0-byte manifest fails closed" "1" \
        "$(run_lib_status "RELEASE_PUBKEY_HEX='$KEY1_HEX'; verify_manifest_signature '$MANIFEST_EMPTY' '$SIG_GOOD'")"

    # Exporting RELEASE_PUBKEY_HEX in the environment must NOT override the baked-in key.
    env_spoof_rc=0
    RELEASE_PUBKEY_HEX="$KEY1_HEX" FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" \
        sh -c '. "$INSTALL"; verify_manifest_signature "$1" "$2"' _ "$MANIFEST" "$SIG_GOOD" >/dev/null 2>&1 \
        || env_spoof_rc=$?
    check_eq "verify_manifest_signature: exported RELEASE_PUBKEY_HEX env var is ignored" "1" "$env_spoof_rc"

    # ── OpenSSL >= 3.0 unavailable: ssh-keygen -Y verify on SHA256SUMS.txt.sshsig ──
    # Before this fallback existed, a missing OpenSSL 3 only WARNED and the
    # install continued unverified. It must now verify with ssh-keygen or refuse.
    SSHSIGN="${SCRIPT_DIR}/release-sshsig-sign.sh"
    if FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; ssh_keygen_supports_verify' \
        && command -v python3 >/dev/null 2>&1; then
        ssh_pub_b64() {
            # $1 = 64 hex chars -> base64 of the ssh-ed25519 wire blob
            printf '%s' "$1" | python3 -I -c '
import base64, struct, sys
k = bytes.fromhex(sys.stdin.read().strip())
s = lambda b: struct.pack(">I", len(b)) + b
print(base64.b64encode(s(b"ssh-ed25519") + s(k)).decode())'
        }
        KEY1_SSH=$(ssh_pub_b64 "$KEY1_HEX")
        SSHSIG_GOOD="$TEST_TMP/SHA256SUMS.txt.sshsig"
        SSHSIG_KEY2="$TEST_TMP/SHA256SUMS-key2.sshsig"
        SSHSIG_EMPTY="$TEST_TMP/SHA256SUMS-empty.sshsig"
        : > "$SSHSIG_EMPTY"

        # The release signing script: converts the PKCS#8 PEM, signs, and
        # must NOT touch the raw .sig sitting next to the manifest.
        cp "$SIG_GOOD" "$TEST_TMP/raw-sig-before"
        sign_rc=0
        "$SSHSIGN" "$TEST_TMP/key1.pem" "$MANIFEST" "$SSHSIG_GOOD" "$KEY1_HEX" >/dev/null 2>&1 || sign_rc=$?
        check_eq "release-sshsig-sign.sh: signs with the release key" "0" "$sign_rc"
        if cmp -s "$SIG_GOOD" "$TEST_TMP/raw-sig-before"; then
            pass "release-sshsig-sign.sh: leaves SHA256SUMS.txt.sig untouched"
        else
            fail "release-sshsig-sign.sh: leaves SHA256SUMS.txt.sig untouched" "raw .sig changed"
        fi
        wrongkey_rc=0
        "$SSHSIGN" "$TEST_TMP/key2.pem" "$MANIFEST" "$TEST_TMP/should-not-exist.sshsig" "$KEY1_HEX" >/dev/null 2>&1 || wrongkey_rc=$?
        check_eq "release-sshsig-sign.sh: refuses a key that is not the expected release key" "1" "$wrongkey_rc"
        if [ -e "$TEST_TMP/should-not-exist.sshsig" ]; then
            fail "release-sshsig-sign.sh: writes nothing for the wrong key" "output file exists"
        else
            pass "release-sshsig-sign.sh: writes nothing for the wrong key"
        fi
        KEY2_HEX_FOR_SIGN="$KEY2_HEX"
        "$SSHSIGN" "$TEST_TMP/key2.pem" "$MANIFEST" "$SSHSIG_KEY2" "$KEY2_HEX_FOR_SIGN" >/dev/null 2>&1

        # A signature in another namespace, from a native OpenSSH key.
        ssh-keygen -q -t ed25519 -N '' -f "$TEST_TMP/nskey" >/dev/null 2>&1
        NSKEY_SSH=$(awk '{print $2}' "$TEST_TMP/nskey.pub")
        ssh-keygen -q -Y sign -f "$TEST_TMP/nskey" -n other-namespace < "$MANIFEST" > "$TEST_TMP/ns-other.sshsig" 2>/dev/null
        ssh-keygen -q -Y sign -f "$TEST_TMP/nskey" -n freenet-release < "$MANIFEST" > "$TEST_TMP/ns-right.sshsig" 2>/dev/null

        NO_OSSL="find_openssl_v3() { return 1; }; RELEASE_PUBKEY_HEX='$KEY1_HEX'; RELEASE_PUBKEY_SSH_ED25519='$KEY1_SSH'"

        ssh_good_out=$(run_lib_output "$NO_OSSL; verify_manifest_signature '$MANIFEST' '$SIG_GOOD' '$SSHSIG_GOOD'; echo RC=\$?")
        case "$ssh_good_out" in
            *"Release manifest signature verified."*"RC=0"*)
                pass "verify_manifest_signature: no OpenSSL 3, valid .sshsig verifies with ssh-keygen"
                ;;
            *)
                fail "verify_manifest_signature: no OpenSSL 3, valid .sshsig verifies with ssh-keygen" "output was: $ssh_good_out"
                ;;
        esac
        check_eq "verify_manifest_signature: no OpenSSL 3, .sshsig over tampered manifest fails closed" "1" \
            "$(run_lib_status "$NO_OSSL; verify_manifest_signature '$MANIFEST_TAMPERED' '$SIG_GOOD' '$SSHSIG_GOOD'")"
        check_eq "verify_manifest_signature: no OpenSSL 3, .sshsig from another key fails closed" "1" \
            "$(run_lib_status "$NO_OSSL; verify_manifest_signature '$MANIFEST' '$SIG_GOOD' '$SSHSIG_KEY2'")"
        check_eq "verify_manifest_signature: no OpenSSL 3, empty .sshsig is rejected" "1" \
            "$(run_lib_status "$NO_OSSL; verify_manifest_signature '$MANIFEST' '$SIG_GOOD' '$SSHSIG_EMPTY'")"
        check_eq "verify_manifest_signature: no OpenSSL 3, .sshsig in another namespace fails closed" "1" \
            "$(run_lib_status "find_openssl_v3() { return 1; }; RELEASE_PUBKEY_SSH_ED25519='$NSKEY_SSH'; verify_manifest_signature '$MANIFEST' '$SIG_GOOD' '$TEST_TMP/ns-other.sshsig'")"
        check_eq "verify_manifest_signature: control: the same key in the release namespace verifies" "0" \
            "$(run_lib_status "find_openssl_v3() { return 1; }; RELEASE_PUBKEY_SSH_ED25519='$NSKEY_SSH'; verify_manifest_signature '$MANIFEST' '$SIG_GOOD' '$TEST_TMP/ns-right.sshsig'")"

        # Warn-only: a release that publishes no .sshsig (or a call without
        # one) warns loudly and continues; the installer then relies on the
        # SHA256 checks alone. It never refuses for lack of a verifier.
        missing_out=$(run_lib_output "$NO_OSSL; verify_manifest_signature '$MANIFEST' '$SIG_GOOD' '$TEST_TMP/no-such.sshsig'; echo RC=\$?")
        case "$missing_out" in
            *"was NOT verified"*"SHA256SUMS.txt.sshsig is not published"*"RC=0"*)
                pass "verify_manifest_signature: no OpenSSL 3, missing .sshsig warns and continues"
                ;;
            *)
                fail "verify_manifest_signature: no OpenSSL 3, missing .sshsig warns and continues" "output was: $missing_out"
                ;;
        esac
        check_eq "verify_manifest_signature: no OpenSSL 3, no .sshsig argument warns and continues" "0" \
            "$(run_lib_status "$NO_OSSL; verify_manifest_signature '$MANIFEST' '$SIG_GOOD'")"

        # OpenSSL 3 present but the raw .sig missing: the .sshsig is tried
        # through ssh-keygen. A good one verifies; a bad one stays fatal.
        HAS_OSSL="RELEASE_PUBKEY_HEX='$KEY1_HEX'; RELEASE_PUBKEY_SSH_ED25519='$KEY1_SSH'"
        sshsig_fallback_out=$(run_lib_output "$HAS_OSSL; verify_manifest_signature '$MANIFEST' '$TEST_TMP/no-such.sig' '$SSHSIG_GOOD'; echo RC=\$?")
        case "$sshsig_fallback_out" in
            *"Verified SHA256SUMS.txt.sshsig"*"RC=0"*) pass "verify_manifest_signature: OpenSSL 3, no .sig, good .sshsig verifies through ssh-keygen" ;;
            *) fail "verify_manifest_signature: OpenSSL 3, no .sig, good .sshsig verifies through ssh-keygen" "output was: $sshsig_fallback_out" ;;
        esac
        check_eq "verify_manifest_signature: OpenSSL 3, no .sig, bad .sshsig is fatal" "1" \
            "$(run_lib_status "$HAS_OSSL; verify_manifest_signature '$MANIFEST' '$TEST_TMP/no-such.sig' '$TEST_TMP/ns-other.sshsig'")"

        # OpenSSL 3 present: its verdict is final. A bad raw .sig must NOT fall
        # back to a good .sshsig.
        check_eq "verify_manifest_signature: OpenSSL 3 rejects bad .sig even with a good .sshsig" "1" \
            "$(run_lib_status "RELEASE_PUBKEY_HEX='$KEY1_HEX'; RELEASE_PUBKEY_SSH_ED25519='$KEY1_SSH'; verify_manifest_signature '$MANIFEST' '$SIG_KEY2' '$SSHSIG_GOOD'")"

        # Exporting the OpenSSH key in the environment must not override the pinned one.
        ssh_env_rc=0
        RELEASE_PUBKEY_SSH_ED25519="$KEY1_SSH" FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" \
            sh -c '. "$INSTALL"; find_openssl_v3() { return 1; }; verify_manifest_signature "$1" "$2" "$3"' \
            _ "$MANIFEST" "$SIG_GOOD" "$SSHSIG_GOOD" >/dev/null 2>&1 || ssh_env_rc=$?
        check_eq "verify_manifest_signature: exported RELEASE_PUBKEY_SSH_ED25519 env var is ignored" "1" "$ssh_env_rc"

        # An ssh-keygen without -Y verify (OpenSSH 8.0) counts as no verifier.
        mkdir -p "$TEST_TMP/oldssh"
        cat > "$TEST_TMP/oldssh/ssh-keygen" <<'OLDSSH'
#!/bin/sh
echo 'Unsupported operation for -Y: verify' >&2
exit 1
OLDSSH
        chmod +x "$TEST_TMP/oldssh/ssh-keygen"
        check_eq "ssh_keygen_supports_verify: rejects OpenSSH 8.0 (no -Y verify)" "1" \
            "$(run_lib_status "PATH='$TEST_TMP/oldssh':\$PATH; ssh_keygen_supports_verify")"
        for old_msg in 'ssh-keygen: illegal option -- Y' 'ssh-keygen: unknown option -- Y' 'unknown option -- Y'; do
            printf '#!/bin/sh\necho "%s" >&2\nexit 1\n' "$old_msg" > "$TEST_TMP/oldssh/ssh-keygen"
            chmod +x "$TEST_TMP/oldssh/ssh-keygen"
            check_eq "ssh_keygen_supports_verify: rejects the real old message: $old_msg" "1" \
                "$(run_lib_status "PATH='$TEST_TMP/oldssh':\$PATH; ssh_keygen_supports_verify")"
        done
        check_eq "ssh_keygen_supports_verify: accepts this host's ssh-keygen" "0" \
            "$(run_lib_status "ssh_keygen_supports_verify")"
    else
        fail "ssh-keygen test setup" "ssh-keygen with -Y verify, or python3, is not available to run SSHSIG tests"
    fi

    # ── no verifier at all (PATH without openssl or ssh-keygen) ──
    mkdir -p "$TEST_TMP/minpath"
    for tool in awk mktemp rm wc tr cat od dd sed head grep id printf; do
        tool_path=$(command -v "$tool" 2>/dev/null || true)
        case "$tool_path" in
            /*) ln -sf "$tool_path" "$TEST_TMP/minpath/$tool" ;;
        esac
    done
    NO_VERIFIER="PATH='$TEST_TMP/minpath'; find_openssl_v3() { return 1; }"
    none_out=$(run_lib_output "$NO_VERIFIER; verify_manifest_signature '$MANIFEST' '$SIG_GOOD' '$TEST_TMP/no-such.sshsig'; echo RC=\$?")
    case "$none_out" in
        *"was NOT verified"*"Neither OpenSSL >= 3.0 nor ssh-keygen"*"brew install openssl@3"*"openssl3"*"EPEL"*"Amazon Linux 2023"*"OpenSSH >= 8.1"*"Debian 10"*"RC=0"*)
            pass "verify_manifest_signature: no verifier available warns clearly, names how to get one, and continues"
            ;;
        *)
            fail "verify_manifest_signature: no verifier available warns clearly, names how to get one, and continues" "output was: $none_out"
            ;;
    esac
    check_eq "verify_manifest_signature: no verifier, ssh-keygen without -Y verify, warns and continues" "0" \
        "$(run_lib_status "$NO_VERIFIER; PATH='$TEST_TMP/oldssh':\$PATH; verify_manifest_signature '$MANIFEST' '$SIG_GOOD' '$TEST_TMP/no-such.sshsig'")"
else
    fail "openssl ed25519 test setup" "OpenSSL >= 3.0 not available to run ed25519 signature tests"
fi

# ── install.sh never refuses for lack of a verifier, and has no opt-out for it ──
if grep -q 'FREENET_INSTALL_SKIP_VERIFY' "$INSTALL"; then
    fail "install.sh has no signature-verification opt-out variable" "FREENET_INSTALL_SKIP_VERIFY is referenced"
else
    pass "install.sh has no signature-verification opt-out variable"
fi
# An empty .sshsig is a bad signature, not a missing one: still fatal.
: > "$TEST_TMP/empty.sshsig"
check_eq "verify_manifest_signature: an empty .sshsig is fatal when ssh-keygen can verify" "1" \
    "$(run_lib_status "find_openssl_v3() { return 1; }; ssh_keygen_supports_verify() { return 0; }; verify_manifest_signature '$MANIFEST' '$SIG_GOOD' '$TEST_TMP/empty.sshsig'")"

# ── main(): a signature that cannot be downloaded does not stop the install ──
# Drives the real main() with the network stubbed: the manifest downloads, no
# signature file does, and everything after the verification step fails. The
# run must get PAST the signature step (the later "Failed to download freenet
# binary" error) after warning loudly, and must never say it refused for a
# missing signature.
run_main_stubbed() {
    mkdir -p "$TEST_TMP/mainhome" "$TEST_TMP/maininst"
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" HOME="$TEST_TMP/mainhome" \
        FREENET_INSTALL_DIR="$TEST_TMP/maininst" FREENET_VERSION=0.2.177 sh -c '
        . "$INSTALL"
        download() { printf "abc  freenet-x.tar.gz\n" > "$2"; }
        try_download() { return 1; }
        eval "$1"
        main
    ' _ "$1" 2>&1 || true
}
main_nosig_out=$(run_main_stubbed 'find_openssl_v3() { return 1; }; ssh_keygen_supports_verify() { return 1; }')
case "$main_nosig_out" in
    *"Could not download SHA256SUMS.txt.sig"*"was NOT verified"*"Failed to download freenet binary"*)
        case "$main_nosig_out" in
            *"refusing to install an unverified"*) fail "main: no verifier and no .sig downloaded continues past verification" "output refused: $main_nosig_out" ;;
            *) pass "main: no verifier and no .sig downloaded continues past verification" ;;
        esac ;;
    *) fail "main: no verifier and no .sig downloaded continues past verification" "output was: $main_nosig_out" ;;
esac
if [ -n "$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; find_openssl_v3 || true')" ]; then
    main_ossl_out=$(run_main_stubbed 'ssh_keygen_supports_verify() { return 1; }')
    case "$main_ossl_out" in
        *"Could not download SHA256SUMS.txt.sig"*"was NOT verified"*"Failed to download freenet binary"*)
            pass "main: OpenSSL 3, no .sig downloaded and no ssh verifier continues past verification" ;;
        *) fail "main: OpenSSL 3, no .sig downloaded and no ssh verifier continues past verification" "output was: $main_ossl_out" ;;
    esac
    # A .sig that downloads but is wrong still stops the install, before any
    # binary is fetched.
    # shellcheck disable=SC2016  # the stub body is evaluated later, in the sourced shell
    main_badsig_out=$(run_main_stubbed 'try_download() { case "$1" in *.sig) head -c 64 /dev/zero > "$2" ;; *) return 1 ;; esac; }')
    case "$main_badsig_out" in
        *"verification failed"*) pass "main: a downloaded .sig that does not verify stops the install" ;;
        *) fail "main: a downloaded .sig that does not verify stops the install" "output was: $main_badsig_out" ;;
    esac
    case "$main_badsig_out" in
        *"Failed to download freenet binary"*) fail "main: a bad .sig stops before any binary is fetched" "got past verification" ;;
        *) pass "main: a bad .sig stops before any binary is fetched" ;;
    esac
fi

# ── main(): the .sshsig is downloaded and handed to the verifier ──
# main() downloads, so this is a source check: without both lines the ssh-keygen
# path would never see a signature in a real install.
# shellcheck disable=SC2016
main_body=$(awk '/^main\(\) \{/ { f = 1 } f' "$INSTALL")
# shellcheck disable=SC2016
case "$main_body" in
    *'try_download "$sshsig_url" "$tmp_dir/SHA256SUMS.txt.sshsig"'*) pass "main: downloads SHA256SUMS.txt.sshsig" ;;
    *) fail "main: downloads SHA256SUMS.txt.sshsig" "download line not found" ;;
esac
# shellcheck disable=SC2016
case "$main_body" in
    *'verify_manifest_signature "$tmp_dir/SHA256SUMS.txt" "$tmp_dir/SHA256SUMS.txt.sig" "$tmp_dir/SHA256SUMS.txt.sshsig"'*)
        pass "main: passes the .sshsig to verify_manifest_signature" ;;
    *) fail "main: passes the .sshsig to verify_manifest_signature" "call not found" ;;
esac

# ── release-sshsig-sign.sh must never trace ──
# `set -x` would echo the key material into the CI log. `set +x` has to come
# before anything touches the key.
SSHSIGN_SCRIPT="$(dirname "$INSTALL")/release-sshsig-sign.sh"
setx_line=$(grep -n '^set +x$' "$SSHSIGN_SCRIPT" | head -1 | cut -d: -f1)
key_line=$(grep -n '^[^#]*openssl pkey' "$SSHSIGN_SCRIPT" | head -1 | cut -d: -f1)
if [ -n "$setx_line" ] && [ -n "$key_line" ] && [ "$setx_line" -lt "$key_line" ]; then
    pass "release-sshsig-sign.sh: set +x comes before the key is used"
else
    fail "release-sshsig-sign.sh: set +x comes before the key is used" "set +x line=${setx_line:-none}, first key use line=${key_line:-none}"
fi

# ── release public key parity across all copies ────────────────────────────

key_lines=$(grep -cE '^RELEASE_PUBKEY_HEX=' "$INSTALL")
if [ "$key_lines" -eq 1 ] && grep -qE '^RELEASE_PUBKEY_HEX="[0-9a-f]{64}"$' "$INSTALL"; then
    pass "install.sh key: one literal assignment, not taken from environment"
else
    fail "install.sh key" "expected one literal RELEASE_PUBKEY_HEX=\"<64 hex>\" line, found $key_lines"
fi

INSTALL_KEY_HEX=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; printf "%s" "$RELEASE_PUBKEY_HEX"')

RS_KEY_HEX=$(awk '/^const FREENET_RELEASE_PUBKEY: \[u8; 32\] = \[/ { f = 1; next } f && /^\];/ { exit } f' "$UPDATE_RS" \
    | grep -oE '0x[0-9a-fA-F]{2}' | sed 's/^0x//' | tr -d '\n' | tr 'A-F' 'a-f')
check_eq "key parity: install.sh matches FREENET_RELEASE_PUBKEY in update.rs" "$RS_KEY_HEX" "$INSTALL_KEY_HEX"

DER_KEY_HEX=$(tail -c 32 "$DOCKER_KEY_DER" | od -An -v -tx1 | tr -d ' \n')
check_eq "key parity: install.sh matches docker/freenet-node/release-signing-key.der" "$DER_KEY_HEX" "$INSTALL_KEY_HEX"

# Literal PowerShell `$releasePubkeyHex` variable sigil, not shell expansion.
# shellcheck disable=SC2016
ps1_key_lines=$(grep -cE '^\$releasePubkeyHex = ' "$INSTALL_PS1")
# shellcheck disable=SC2016
if [ "$ps1_key_lines" -eq 1 ] && grep -qE '^\$releasePubkeyHex = "[0-9a-f]{64}"$' "$INSTALL_PS1"; then
    pass "install.ps1 key: one literal assignment, not taken from environment"
else
    fail "install.ps1 key" "expected one literal \$releasePubkeyHex = \"<64 hex>\" line, found $ps1_key_lines"
fi
# shellcheck disable=SC2016
PS1_KEY_HEX=$(sed -n 's/^\$releasePubkeyHex = "\([0-9a-f]\{64\}\)"$/\1/p' "$INSTALL_PS1")
check_eq "key parity: install.ps1 matches install.sh" "$INSTALL_KEY_HEX" "$PS1_KEY_HEX"

INSTALL_SSH_B64=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; printf "%s" "$RELEASE_PUBKEY_SSH_ED25519"')
ssh_key_lines=$(grep -cE '^RELEASE_PUBKEY_SSH_ED25519="[A-Za-z0-9+/=]+"$' "$INSTALL")
check_eq "install.sh OpenSSH key: one literal assignment" "1" "$ssh_key_lines"
# Wire blob: uint32 11, "ssh-ed25519", uint32 32, then the 32 key bytes.
SSH_BLOB_HEX=$(printf '%s' "$INSTALL_SSH_B64" | base64 -d 2>/dev/null | od -An -v -tx1 | tr -d ' \n')
check_eq "key parity: install.sh OpenSSH key encodes RELEASE_PUBKEY_HEX" \
    "0000000b7373682d65643235353139""00000020${INSTALL_KEY_HEX}" "$SSH_BLOB_HEX"

WF_KEY_HEX=$(sed -n 's/^[[:space:]]*EXPECTED_PUBKEY_HEX="\([0-9a-f]\{64\}\)"$/\1/p' "$CROSS_COMPILE_YML")
check_eq "key parity: cross-compile.yml matches install.sh" "$INSTALL_KEY_HEX" "$WF_KEY_HEX"

gw_key_lines=$(grep -cE '^RELEASE_PUBKEY_HEX=' "$GATEWAY_UPDATE_SH")
if [ "$gw_key_lines" -eq 1 ] && grep -qE '^RELEASE_PUBKEY_HEX="[0-9a-f]{64}"$' "$GATEWAY_UPDATE_SH"; then
    pass "gateway-auto-update.sh key: one literal assignment, not taken from environment"
else
    fail "gateway-auto-update.sh key" "expected one literal RELEASE_PUBKEY_HEX=\"<64 hex>\" line, found $gw_key_lines"
fi
GW_KEY_HEX=$(sed -n 's/^RELEASE_PUBKEY_HEX="\([0-9a-f]\{64\}\)"$/\1/p' "$GATEWAY_UPDATE_SH")
check_eq "key parity: gateway-auto-update.sh matches install.sh" "$INSTALL_KEY_HEX" "$GW_KEY_HEX"

# ── release workflow publishes the .sshsig that install.sh falls back to ──
# shellcheck disable=SC2016
if grep -qE '^[[:space:]]+bash _src/scripts/release-sshsig-sign\.sh "\$KEY_FILE" SHA256SUMS\.txt SHA256SUMS\.txt\.sshsig ' "$CROSS_COMPILE_YML"; then
    pass "cross-compile.yml: signs SHA256SUMS.txt.sshsig with release-sshsig-sign.sh"
else
    fail "cross-compile.yml: signs SHA256SUMS.txt.sshsig with release-sshsig-sign.sh" "signing step not found"
fi
if grep -qE '^[[:space:]]+SHA256SUMS\.txt\.sshsig$' "$CROSS_COMPILE_YML"; then
    pass "cross-compile.yml: unsigned-release-assets artifact keeps SHA256SUMS.txt.sshsig"
else
    fail "cross-compile.yml: unsigned-release-assets artifact keeps SHA256SUMS.txt.sshsig" "path line not found"
fi
# shellcheck disable=SC2016
draft_step=$(awk '/name: Verify the draft.s signature set with this release.s binary/ { f = 1; next } f && /^      - name:/ { exit } f' "$CROSS_COMPILE_YML")
# shellcheck disable=SC2016
case "$draft_step" in
    *'verify_manifest_signature "$1" /dev/null "$2"'*'DRAFT_DIR/SHA256SUMS.txt.sshsig'*)
        pass "cross-compile.yml: the draft's served .sshsig is verified" ;;
    *) fail "cross-compile.yml: the draft's served .sshsig is verified" "verify step not found in the draft-verification step" ;;
esac
# shellcheck disable=SC2016
if grep -qE '^[[:space:]]+ASSETS="\$ASSETS SHA256SUMS\.txt\.sshsig"$' "$CROSS_COMPILE_YML"; then
    pass "cross-compile.yml: uploads SHA256SUMS.txt.sshsig"
else
    fail "cross-compile.yml: uploads SHA256SUMS.txt.sshsig" "upload line not found"
fi
SIGNER_NS=$(sed -n 's/^NAMESPACE="\(.*\)"$/\1/p' "${SCRIPT_DIR}/release-sshsig-sign.sh")
SIGNER_PRINCIPAL=$(sed -n 's/^PRINCIPAL="\(.*\)"$/\1/p' "${SCRIPT_DIR}/release-sshsig-sign.sh")
INSTALL_NS=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; printf "%s" "$RELEASE_SSHSIG_NAMESPACE"')
INSTALL_PRINCIPAL=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; printf "%s" "$RELEASE_SSHSIG_PRINCIPAL"')
check_eq "sshsig namespace: release-sshsig-sign.sh matches install.sh" "freenet-release" "$SIGNER_NS"
check_eq "sshsig namespace: install.sh matches release-sshsig-sign.sh" "$SIGNER_NS" "$INSTALL_NS"
check_eq "sshsig principal: install.sh matches release-sshsig-sign.sh" "$SIGNER_PRINCIPAL" "$INSTALL_PRINCIPAL"

# ── print_path_instructions / check_path with unset SHELL or PATH ─────────
# Minimal containers, cron, and non-login shells may leave SHELL unset.
# Under `set -eu`, `basename "$SHELL"` used to abort with "SHELL: parameter not set"
# right after installing binaries, skipping PATH instructions and service setup.

# shellcheck disable=SC2016
unset_shell_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    unset SHELL
    print_path_instructions "/tmp/freenet-test-bin"
' 2>&1)
unset_shell_rc=$?
check_eq "print_path_instructions: succeeds with SHELL unset under set -eu" "0" "$unset_shell_rc"
case "$unset_shell_out" in
    *"Add this line to your shell's configuration file."*)
        pass "print_path_instructions: unset SHELL prints generic PATH fallback"
        ;;
    *)
        fail "print_path_instructions: unset SHELL prints generic PATH fallback" "output was: $unset_shell_out"
        ;;
esac

# shellcheck disable=SC2016
empty_shell_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SHELL="" sh -eu -c '
    . "$INSTALL"
    print_path_instructions "/tmp/freenet-test-bin"
' 2>&1)
empty_shell_rc=$?
check_eq "print_path_instructions: succeeds with empty SHELL under set -eu" "0" "$empty_shell_rc"
case "$empty_shell_out" in
    *"Add this line to your shell's configuration file."*)
        pass "print_path_instructions: empty SHELL prints generic PATH fallback"
        ;;
    *)
        fail "print_path_instructions: empty SHELL prints generic PATH fallback" "output was: $empty_shell_out"
        ;;
esac

# The printed PATH fix must name the actual install dir (FREENET_INSTALL_DIR),
# not always ~/.local/bin, and must work when followed: run the printed step
# against a scratch HOME, source the rc file, and check PATH holds the dir.
PP_TMP=$(mktemp -d)
# Prints what PATH is after following the instructions for dir $1 and shell
# $2 (bash: run the printed `echo ... >> ~/.bashrc` or add the printed line;
# sh: add the printed line), with HOME=$PP_TMP/home.
follow_path_fix() {
    rm -rf "${PP_TMP:?}/home"
    mkdir -p "$PP_TMP/home"
    # shellcheck disable=SC2016
    out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" HOME="$PP_TMP/home" SHELL="$2" sh -eu -c '
        . "$INSTALL"
        print_path_instructions "$1"
    ' sh "$1" 2>&1)
    step=$(printf '%s\n' "$out" | sed -n 's/^  //p' | grep -v '^source ' | head -n 1)
    case "$step" in
        "echo '"*) (cd "$PP_TMP/home" && HOME="$PP_TMP/home" sh -c "$step") ;;
        *) printf '%s\n' "$step" > "$PP_TMP/home/.bashrc" ;;
    esac
    # shellcheck disable=SC2016
    env -i HOME="$PP_TMP/home" PATH=/usr/bin:/bin sh -c '. "$HOME/.bashrc"; printf "%s" "$PATH"'
}
for pp_dir in "/opt/freenet/bin" "/opt/My Apps/bin" "/opt/it's here/bin" "/opt/a\$b/bin" '/opt/a\b/bin' '/opt/q"q/bin'; do
    for pp_shell in /bin/bash /bin/sh; do
        pp_path=$(follow_path_fix "$pp_dir" "$pp_shell")
        # The dir is added AND the existing PATH is kept (a line that replaced
        # PATH would break the user's shell).
        pp_keeps=0
        case ":$pp_path:" in *":/usr/bin:"*) pp_keeps=1 ;; esac
        case ":$pp_path:$pp_keeps" in
            *":$pp_dir:"*":1") pass "print_path_instructions ($pp_shell): following it puts $pp_dir on PATH and keeps PATH" ;;
            *) fail "print_path_instructions ($pp_shell): following it puts $pp_dir on PATH and keeps PATH" "PATH after: $pp_path" ;;
        esac
    done
done
pp_path=$(follow_path_fix "$PP_TMP/home/.local/bin" /bin/bash)
case ":$pp_path:" in
    *":$PP_TMP/home/.local/bin:"*) pass "print_path_instructions: default dir still works" ;;
    *) fail "print_path_instructions: default dir still works" "PATH after: $pp_path" ;;
esac
# shellcheck disable=SC2016
pp_default=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" HOME=/home/u SHELL=/bin/bash sh -eu -c '
    . "$INSTALL"
    print_path_instructions /home/u/.local/bin
' 2>&1)
case "$pp_default" in
    *"echo 'export PATH=\"\$HOME/.local/bin:\$PATH\"' >> ~/.bashrc"*) pass "print_path_instructions: default dir keeps the \$HOME form" ;;
    *) fail "print_path_instructions: default dir keeps the \$HOME form" "got: $pp_default" ;;
esac
# shellcheck disable=SC2016
pp_custom=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" HOME=/home/u SHELL=/bin/bash sh -eu -c '
    . "$INSTALL"
    print_path_instructions /opt/freenet/bin
' 2>&1)
case "$pp_custom" in
    *".local/bin"*) fail "print_path_instructions: a custom dir is never told to add ~/.local/bin" "got: $pp_custom" ;;
    *) pass "print_path_instructions: a custom dir is never told to add ~/.local/bin" ;;
esac
# shellcheck disable=SC2016
pp_fish=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" HOME=/home/u SHELL=/usr/bin/fish sh -eu -c '
    . "$INSTALL"
    print_path_instructions "/opt/My Apps/bin"
' 2>&1)
case "$pp_fish" in
    *"fish_add_path '/opt/My Apps/bin'"*) pass "print_path_instructions (fish): names the quoted install dir" ;;
    *) fail "print_path_instructions (fish): names the quoted install dir" "got: $pp_fish" ;;
esac
# fish reads \\ and \' as escapes inside single quotes, so its argument is
# quoted differently; parse it with fish itself when fish is installed.
if command -v fish >/dev/null 2>&1; then
    # shellcheck disable=SC1003,SC2016
    for pp_dir in "/opt/My Apps/bin" "/opt/it's/bin" '/opt/a\b/bin' '/opt/end\' '/opt/x\'"'"'y' '/opt/a$b' '/opt/a(b)' '/opt/~x' '/opt/{a,b}' '/opt/a*b'; do
        # shellcheck disable=SC2016
        pp_arg=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" HOME=/home/u SHELL=/usr/bin/fish sh -eu -c '
            . "$INSTALL"
            print_path_instructions "$1"
        ' sh "$pp_dir" 2>&1 | sed -n 's/^  fish_add_path //p')
        pp_parsed=$(fish --no-config -c "printf '%s' $pp_arg" 2>&1)
        check_eq "print_path_instructions (fish): argument parses back to $pp_dir" "$pp_dir" "$pp_parsed"
    done
else
    printf 'SKIP  print_path_instructions (fish): fish not installed, quoting not checked\n'
fi
# zsh gets the same one-liner as bash, with ~/.zshrc.
# shellcheck disable=SC2016
pp_zsh=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" HOME=/home/u SHELL=/bin/zsh sh -eu -c '
    . "$INSTALL"
    print_path_instructions /opt/freenet/bin
' 2>&1)
case "$pp_zsh" in
    *"echo 'export PATH=\"/opt/freenet/bin:\$PATH\"' >> ~/.zshrc"*"source ~/.zshrc"*) pass "print_path_instructions (zsh): one-liner for ~/.zshrc" ;;
    *) fail "print_path_instructions (zsh): one-liner for ~/.zshrc" "got: $pp_zsh" ;;
esac
# shellcheck disable=SC2016
pp_zsh_q=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" HOME=/home/u SHELL=/bin/zsh sh -eu -c '
    . "$INSTALL"
    print_path_instructions "/opt/My Apps/bin"
' 2>&1)
case "$pp_zsh_q" in
    *"adding this line to ~/.zshrc:"*"  export PATH='/opt/My Apps/bin':"*"source ~/.zshrc"*) pass "print_path_instructions (zsh): quoted dir gets the line for ~/.zshrc" ;;
    *) fail "print_path_instructions (zsh): quoted dir gets the line for ~/.zshrc" "got: $pp_zsh_q" ;;
esac
rm -rf "$PP_TMP"

# Leading '-' (e.g. login-shell style `-bash`) and empty PATH must not abort
# (using POSIX parameter expansion avoids calling external `basename`).
# shellcheck disable=SC2016
dash_shell_rc=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SHELL="-bash" sh -eu -c '
    . "$INSTALL"
    print_path_instructions "/tmp/freenet-test-bin" >/dev/null
' 2>&1; echo $?)
check_eq "print_path_instructions: handles leading-dash SHELL under set -eu" "0" "$dash_shell_rc"

# shellcheck disable=SC2016
bash_no_path_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SHELL="/bin/bash/" sh -eu -c '
    . "$INSTALL"
    PATH=""
    print_path_instructions "/tmp/freenet-test-bin"
' 2>&1)
bash_no_path_rc=$?
check_eq "print_path_instructions: succeeds for bash with empty PATH under set -eu" "0" "$bash_no_path_rc"
case "$bash_no_path_out" in
    *"~/.bashrc"*)
        pass "print_path_instructions: bash SHELL prints ~/.bashrc instructions"
        ;;
    *)
        fail "print_path_instructions: bash SHELL prints ~/.bashrc instructions" "output was: $bash_no_path_out"
        ;;
esac

# shellcheck disable=SC2016
unset_path_rc=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    unset PATH
    if check_path "/tmp/freenet-test-bin"; then exit 2; fi
' >/dev/null 2>&1; echo $?)
check_eq "check_path: returns 1 cleanly with PATH unset under set -eu" "0" "$unset_path_rc"

# shellcheck disable=SC2016
path_match_rc=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:/tmp/freenet-test-bin:/bin"
    check_path "/tmp/freenet-test-bin"
' >/dev/null 2>&1; echo $?)
check_eq "check_path: returns 0 when dir is present in PATH" "0" "$path_match_rc"

# shellcheck disable=SC2016
path_prefix_rc=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    PATH="/tmp/freenet-test-bin2"
    if check_path "/tmp/freenet-test-bin"; then exit 2; fi
' >/dev/null 2>&1; echo $?)
check_eq "check_path: does not match partial directory prefix" "0" "$path_prefix_rc"

# shellcheck disable=SC2016
path_empty_rc=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    PATH=""
    if check_path "/tmp/freenet-test-bin"; then exit 2; fi
' >/dev/null 2>&1; echo $?)
check_eq "check_path: returns 1 cleanly when PATH is empty" "0" "$path_empty_rc"

# ── freenet_cmd / print_closing_hints: follow-up commands must run the binary just installed ──

FC_TMP=$(mktemp -d)
mkdir -p "$FC_TMP/bin" "$FC_TMP/old" "$FC_TMP/My Apps/bin"
for d in "$FC_TMP/bin" "$FC_TMP/old" "$FC_TMP/My Apps/bin"; do
    printf '#!/bin/sh\nexit 0\n' > "$d/freenet"
    chmod +x "$d/freenet"
done

# shellcheck disable=SC2016
cmd_on_path=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:$FC_TMP/bin:/bin"
    freenet_cmd "$FC_TMP/bin/freenet"
' 2>&1)
check_eq "freenet_cmd: bare command when freenet on PATH is the installed binary" "freenet" "$cmd_on_path"

# shellcheck disable=SC2016
cmd_off_path=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:/bin"
    freenet_cmd "$FC_TMP/bin/freenet"
' 2>&1)
check_eq "freenet_cmd: full path when the install dir is not on PATH" "$FC_TMP/bin/freenet" "$cmd_off_path"

# An older copy earlier on PATH (e.g. ~/.cargo/bin from `cargo install`) would
# run instead of the binary just installed, so the bare name must not be shown.
# shellcheck disable=SC2016
cmd_shadowed=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" sh -eu -c '
    . "$INSTALL"
    PATH="$FC_TMP/old:$FC_TMP/bin:/usr/bin:/bin"
    freenet_cmd "$FC_TMP/bin/freenet"
' 2>&1)
check_eq "freenet_cmd: full path when an older freenet comes earlier on PATH" "$FC_TMP/bin/freenet" "$cmd_shadowed"

# shellcheck disable=SC2016
cmd_spaces=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:/bin"
    freenet_cmd "$FC_TMP/My Apps/bin/freenet"
' 2>&1)
check_eq "freenet_cmd: single-quotes a path with spaces" "'$FC_TMP/My Apps/bin/freenet'" "$cmd_spaces"

# The quoted form must run when pasted into a shell. Only run it if it is the
# quoted path, and with a minimal PATH, so a regression to a bare `freenet` can
# never start a freenet installed on the host.
case "$cmd_spaces" in
    "'$FC_TMP/"*)
        spaces_rc=$(env -i PATH=/usr/bin:/bin sh -c "$cmd_spaces" >/dev/null 2>&1; echo $?)
        check_eq "freenet_cmd: the quoted path with spaces runs when pasted" "0" "$spaces_rc"
        ;;
    *)
        fail "freenet_cmd: the quoted path with spaces runs when pasted" "not a quoted path: $cmd_spaces"
        ;;
esac

# shellcheck disable=SC2016
cmd_quote=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:/bin"
    freenet_cmd "/opt/it'"'"'s/freenet"
' 2>&1)
check_eq "freenet_cmd: escapes a single quote in the path" "'/opt/it'\\''s/freenet'" "$cmd_quote"

# shellcheck disable=SC2016
svc_hint=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:/bin"
    print_service_success user "$FC_TMP/bin/freenet" start
' 2>&1)
case "$svc_hint" in
    *"Start it with: $FC_TMP/bin/freenet service start"*) pass "print_service_success: uses the full path when not on PATH" ;;
    *) fail "print_service_success: uses the full path when not on PATH" "got: $svc_hint" ;;
esac

# shellcheck disable=SC2016
closing_off=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:/bin"
    print_closing_hints "$FC_TMP/bin"
' 2>&1)
case "$closing_off" in
    *"  $FC_TMP/bin/freenet network"*"  $FC_TMP/bin/freenet uninstall"*) pass "print_closing_hints: full path in the run and uninstall lines when not on PATH" ;;
    *) fail "print_closing_hints: full path in the run and uninstall lines when not on PATH" "got: $closing_off" ;;
esac
trailing_comment=$(printf '%s\n' "$closing_off" | grep -E '(network|uninstall|\| sh)[[:space:]]+#' || true)
check_eq "print_closing_hints: no trailing comment on a command line" "" "$trailing_comment"

# A backslash in the install dir must survive into the printed line (dash's
# echo would turn \t into a tab).
# shellcheck disable=SC2016
closing_bs=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:/bin"
    print_closing_hints "/opt/a\tb"
' 2>&1)
case "$closing_bs" in
    *"  '/opt/a\tb/freenet' network"*"  '/opt/a\tb/freenet' uninstall"*) pass "print_closing_hints: backslash in the path is printed literally" ;;
    *) fail "print_closing_hints: backslash in the path is printed literally" "got: $closing_bs" ;;
esac

# shellcheck disable=SC2016
sys_hint=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    print_service_success system "/opt/My Apps/freenet" start
' 2>&1)
case "$sys_hint" in
    *"Start it with: sudo '/opt/My Apps/freenet' service start --system"*) pass "print_service_success (system): quotes a path with spaces" ;;
    *) fail "print_service_success (system): quotes a path with spaces" "got: $sys_hint" ;;
esac

# shellcheck disable=SC2016
closing_on=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:$FC_TMP/bin:/bin"
    print_closing_hints "$FC_TMP/bin"
' 2>&1)
case "$closing_on" in
    *"  freenet network"*"  freenet uninstall"*) pass "print_closing_hints: bare command when on PATH" ;;
    *) fail "print_closing_hints: bare command when on PATH" "got: $closing_on" ;;
esac

# Closing output order: when a service started the node, the first line says
# the service started and where the dashboard is; then the PATH fix (only when
# the install dir is not on PATH); then the uninstall text.
# shellcheck disable=SC2016
closing_run_off=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" SHELL=/bin/bash sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:/bin"
    print_closing_hints "$FC_TMP/bin" 1
' 2>&1)
first_line=$(printf '%s\n' "$closing_run_off" | sed '/^[[:space:]]*$/d' | head -n 1)
case "$first_line" in
    *"Freenet service started. Open http://127.0.0.1:7509/"*) pass "print_closing_hints (running): first line says the service started, with the dashboard URL" ;;
    *) fail "print_closing_hints (running): first line says the service started, with the dashboard URL" "first line: $first_line" ;;
esac
case "$closing_run_off" in
    *"Freenet service started"*"is not in your PATH"*"To uninstall Freenet completely"*) pass "print_closing_hints (running): order is running, PATH fix, uninstall" ;;
    *) fail "print_closing_hints (running): order is running, PATH fix, uninstall" "got: $closing_run_off" ;;
esac
case "$closing_run_off" in
    *"To run Freenet manually"*) fail "print_closing_hints (running): no manual-run hint" "got: $closing_run_off" ;;
    *) pass "print_closing_hints (running): no manual-run hint" ;;
esac
case "$closing_off" in
    *"freenet network"*"Once running, open http://127.0.0.1:7509/"*"is not in your PATH"*"To uninstall Freenet completely"*) pass "print_closing_hints (not running): order is run hint, dashboard, PATH fix, uninstall" ;;
    *) fail "print_closing_hints (not running): order is run hint, dashboard, PATH fix, uninstall" "got: $closing_off" ;;
esac
case "$closing_off" in
    *"Freenet service started"*) fail "print_closing_hints (not running): never claims the service started" "got: $closing_off" ;;
    *) pass "print_closing_hints (not running): never claims the service started" ;;
esac
path_count=$(printf '%s\n' "$closing_run_off" | grep -c "is not in your PATH" || true)
check_eq "print_closing_hints (running): PATH fix printed exactly once" "1" "$path_count"

# -- print_closing_hints after a SYSTEM service: uninstall needs sudo and the full path --
# The installer chose a system service, so a later non-root `freenet uninstall`
# fails with "Permission denied", and a bare `sudo freenet` fails with
# "command not found" (sudo's secure_path skips ~/.local/bin). The closing text
# must say sudo, name the binary by its absolute path even when it is on PATH,
# and must not tell the user to avoid sudo.
# shellcheck disable=SC2016
closing_sys=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:$FC_TMP/bin:/bin"
    print_closing_hints "$FC_TMP/bin" 1 0 system
' 2>&1)
case "$closing_sys" in
    *"  sudo $FC_TMP/bin/freenet uninstall"*) pass "print_closing_hints (system): uninstall line uses sudo and the full path" ;;
    *) fail "print_closing_hints (system): uninstall line uses sudo and the full path" "got: $closing_sys" ;;
esac
case "$closing_sys" in
    *"Do NOT prefix"*) fail "print_closing_hints (system): does not forbid sudo" "got: $closing_sys" ;;
    *) pass "print_closing_hints (system): does not forbid sudo" ;;
esac
# shellcheck disable=SC2016
closing_sys_sp=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    PATH="/usr/bin:/bin"
    print_closing_hints "/opt/My Apps" 1 0 system
' 2>&1)
case "$closing_sys_sp" in
    *"  sudo '/opt/My Apps/freenet' uninstall"*) pass "print_closing_hints (system): quotes a path with spaces" ;;
    *) fail "print_closing_hints (system): quotes a path with spaces" "got: $closing_sys_sp" ;;
esac
case "$closing_on" in
    *"Do NOT prefix these commands with 'sudo'"*) pass "print_closing_hints (no system service): still warns against sudo" ;;
    *) fail "print_closing_hints (no system service): still warns against sudo" "got: $closing_on" ;;
esac

# apply_linux_service_start records which kind of service it set up, so main
# can pass it to print_closing_hints. It records the mode even when the start
# fails: the unit is installed either way.
# shellcheck disable=SC2016
mode_sys=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    is_root() { return 0; }
    apply_linux_service_start system /bin/false start >/dev/null 2>&1
    printf "%s" "$installed_service_mode"
' 2>&1)
check_eq "apply_linux_service_start (system, start fails): records system mode" "system" "$mode_sys"
# shellcheck disable=SC2016
mode_sys_none=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    apply_linux_service_start system /bin/true none >/dev/null 2>&1
    printf "%s" "$installed_service_mode"
' 2>&1)
check_eq "apply_linux_service_start (system, no start): records system mode" "system" "$mode_sys_none"
# shellcheck disable=SC2016
mode_user=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    apply_linux_service_start user /bin/true start >/dev/null 2>&1
    printf "%s" "$installed_service_mode"
' 2>&1)
check_eq "apply_linux_service_start (user): records user mode" "user" "$mode_user"

# -- setup_service as root with no SUDO_USER: advice must work for curl | sh --
# Someone who ran `curl ... | sh` from a root login has no install.sh file, so
# the hint must not tell them to run `sh install.sh`.
# shellcheck disable=SC2016
root_nosudo=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    unset SUDO_USER
    os=linux
    systemd_running() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    selinux_active() { return 1; }
    resolve_service_action() { echo system; }
    is_root() { return 0; }
    setup_service /root/.local/bin/freenet 0
' 2>&1)
case "$root_nosudo" in
    *"sh install.sh"*) fail "setup_service (root, no SUDO_USER): no hint to run a local install.sh" "got: $root_nosudo" ;;
    *) pass "setup_service (root, no SUDO_USER): no hint to run a local install.sh" ;;
esac
case "$root_nosudo" in
    *"curl -fsSL https://freenet.org/install.sh | sh"*) pass "setup_service (root, no SUDO_USER): shows the curl | sh command to re-run" ;;
    *) fail "setup_service (root, no SUDO_USER): shows the curl | sh command to re-run" "got: $root_nosudo" ;;
esac
# The `service install` commands warn_unsupervised suggests fail from a root
# login with no SUDO_USER, so they must not follow the advice above.
case "$root_nosudo" in
    *"service install"*) fail "setup_service (root, no SUDO_USER): no service install commands that fail as root" "got: $root_nosudo" ;;
    *) pass "setup_service (root, no SUDO_USER): no service install commands that fail as root" ;;
esac
# `curl | sudo sh` where the service user cannot run the binary, or cannot
# write its directory: the advice is to re-run WITHOUT sudo, so the
# `sudo ... service install --system` command (a unit that cannot start or
# cannot update) must not follow it.
for guard in exec write; do
    # shellcheck disable=SC2016
    guard_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" GUARD="$guard" sh -eu -c '
        . "$INSTALL"
        os=linux
        SUDO_USER=alice
        getent() { return 1; }
        systemd_running() { return 0; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
        selinux_active() { return 1; }
        resolve_service_action() { echo system; }
        is_root() { return 0; }
        sudo() {
            case "$GUARD:$*" in
                exec:*"test -x"*|write:*"test -w"*) return 1 ;;
            esac
            return 0
        }
        setup_service /root/.local/bin/freenet 0
    ' 2>&1)
    case "$guard_out" in
        *"WITHOUT sudo"*"service install"*) fail "setup_service (sudo, binary $guard guard): no service install commands after the re-run advice" "got: $guard_out" ;;
        *"WITHOUT sudo"*) pass "setup_service (sudo, binary $guard guard): no service install commands after the re-run advice" ;;
        *) fail "setup_service (sudo, binary $guard guard): no service install commands after the re-run advice" "guard not reached: $guard_out" ;;
    esac
done

# warn_unsupervised's commands are pasteable: quoted path, no trailing comment.
# shellcheck disable=SC2016
unsup=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    is_root() { return 1; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    other_system_unit() { :; }
    warn_unsupervised "/opt/My Apps/freenet"
' 2>&1)
case "$unsup" in
    *"  sudo '/opt/My Apps/freenet' service install --system"*"  '/opt/My Apps/freenet' service install"*) pass "warn_unsupervised: quotes the path in both commands" ;;
    *) fail "warn_unsupervised: quotes the path in both commands" "got: $unsup" ;;
esac
unsup_comment=$(printf '%s\n' "$unsup" | grep -E 'service install( --system)?[[:space:]]+#' || true)
check_eq "warn_unsupervised: no trailing comment on a command line" "" "$unsup_comment"
dash_count=$(printf '%s\n' "$closing_off" | grep -c "127.0.0.1:7509" || true)
check_eq "print_closing_hints (not running): dashboard URL printed exactly once" "1" "$dash_count"
case "$closing_on" in
    *"is not in your PATH"*) fail "print_closing_hints: no PATH fix when the install dir is on PATH" "got: $closing_on" ;;
    *) pass "print_closing_hints: no PATH fix when the install dir is on PATH" ;;
esac

# print_service_running is what tells the closing block the node is running.
# shellcheck disable=SC2016
running_flag=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    freenet_running=0
    print_service_running user start >/dev/null
    printf "%s" "$freenet_running"
' 2>&1)
check_eq "print_service_running: marks the node as running" "1" "$running_flag"

# main() must print the closing hints through print_closing_hints, not inline
# echoes that bypass freenet_cmd.
main_body=$(sed -n '/^main() {/,/^}/p' "$INSTALL")
# shellcheck disable=SC2016
case "$main_body" in
    *'print_closing_hints "$install_dir" "$freenet_running" "$loop_hint_shown" "$installed_service_mode"'*) pass "main: prints closing hints via print_closing_hints" ;;
    *) fail "main: prints closing hints via print_closing_hints" "main() does not call print_closing_hints with the running and loop-hint flags" ;;
esac
# main() starts from "not running"; only print_service_running may set it.
case "$main_body" in
    *"freenet_running=0"*) pass "main: starts with freenet_running=0" ;;
    *) fail "main: starts with freenet_running=0" "main() does not initialise freenet_running to 0" ;;
esac
# Under `set -u`, an unset installed_service_mode would abort main() whenever
# setup_service never runs (macOS, FREENET_NO_SERVICE=1, no systemd).
case "$main_body" in
    *'installed_service_mode=""'*) pass "main: starts with installed_service_mode empty" ;;
    *) fail "main: starts with installed_service_mode empty" "main() does not initialise installed_service_mode" ;;
esac
case "$main_body" in
    *"freenet_running=1"*) fail "main: never sets freenet_running=1 itself" "found freenet_running=1 in main()" ;;
    *) pass "main: never sets freenet_running=1 itself" ;;
esac
# The PATH fix belongs below "Freenet service started", so main() must not print it
# before the service prompt.
case "$main_body" in
    *print_path_instructions*) fail "main: PATH fix only in the closing block" "main() prints PATH instructions itself" ;;
    *) pass "main: PATH fix only in the closing block" ;;
esac
case "$main_body" in
    *"freenet network"*|*"freenet uninstall"*|*"freenet service "*) fail "main: no bare 'freenet' command hints" "found an inline freenet command hint in main()" ;;
    *) pass "main: no bare 'freenet' command hints" ;;
esac

# shellcheck disable=SC2016
macos_hint=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" FC_TMP="$FC_TMP" sh -eu -c '
    . "$INSTALL"
    os="macos"
    PATH="/usr/bin:/bin"
    setup_service "$FC_TMP/bin/freenet" 0 0 0
' 2>&1)
case "$macos_hint" in
    *"Start it with: $FC_TMP/bin/freenet service start"*) pass "setup_service (macOS): start hint uses the full path when not on PATH" ;;
    *) fail "setup_service (macOS): start hint uses the full path when not on PATH" "got: $macos_hint" ;;
esac

rm -rf "$FC_TMP"

# ── parse_tag_from_release_url & get_latest_version ────────────────────────

got_tag=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    parse_tag_from_release_url "https://github.com/freenet/freenet-core/releases/tag/v0.2.174"
')
check_eq "parse_tag_from_release_url: strips leading v" "0.2.174" "$got_tag"

got_tag_q=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    parse_tag_from_release_url "https://github.com/freenet/freenet-core/releases/tag/0.2.174-rc.1/?x=1#frag"
')
check_eq "parse_tag_from_release_url: strips query, fragment, trailing slash" "0.2.174-rc.1" "$got_tag_q"

got_tag_cr=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    url=$(printf "https://github.com/freenet/freenet-core/releases/tag/v0.2.175\r")
    parse_tag_from_release_url "$url"
')
check_eq "parse_tag_from_release_url: strips CR from HTTP Location header" "0.2.175" "$got_tag_cr"

check_eq "parse_tag_from_release_url: rejects /releases/latest" "1" \
    "$(run_lib_status "parse_tag_from_release_url 'https://github.com/freenet/freenet-core/releases/latest'")"
check_eq "parse_tag_from_release_url: rejects unrelated repo" "1" \
    "$(run_lib_status "parse_tag_from_release_url 'https://github.com/evil/freenet-core/releases/tag/v1.0.0'")"
check_eq "parse_tag_from_release_url: rejects nested path" "1" \
    "$(run_lib_status "parse_tag_from_release_url 'https://github.com/freenet/freenet-core/releases/tag/v0.2.174/extra'")"
check_eq "parse_tag_from_release_url: rejects empty URL" "1" \
    "$(run_lib_status "parse_tag_from_release_url ''")"
check_eq "parse_tag_from_release_url: rejects bare v tag" "1" \
    "$(run_lib_status "parse_tag_from_release_url 'https://github.com/freenet/freenet-core/releases/tag/v'")"
check_eq "parse_tag_from_release_url: rejects non-semver tag (triggers API fallback)" "1" \
    "$(run_lib_status "parse_tag_from_release_url 'https://github.com/freenet/freenet-core/releases/tag/not-a-ver'")"

# Exercise fetch_latest_version_redirect with stubbed curl and wget, and
# fetch_latest_version_api with valid and 403 rate-limit JSON.
# shellcheck disable=SC2016
got_curl_redir=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    has_cmd() { [ "$1" = "curl" ]; }
    curl() { printf "%s" "https://github.com/freenet/freenet-core/releases/tag/v0.2.174"; }
    fetch_latest_version_redirect
')
check_eq "fetch_latest_version_redirect: curl effective URL parses version" "0.2.174" "$got_curl_redir"

# shellcheck disable=SC2016
got_wget_redir=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    has_cmd() { [ "$1" = "wget" ]; }
    wget() {
        printf "  HTTP/1.1 302 Found\r\n" >&2
        printf "  Location: https://github.com/freenet/freenet-core/releases/tag/v0.2.175\r\n" >&2
        printf "Location: https://github.com/freenet/freenet-core/releases/tag/v0.2.175 [following]\n" >&2
    }
    fetch_latest_version_redirect
')
check_eq "fetch_latest_version_redirect: wget Location header parses version" "0.2.175" "$got_wget_redir"

# shellcheck disable=SC2016
got_api_ok=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    has_cmd() { [ "$1" = "curl" ]; }
    curl() { printf "{\n  \"tag_name\": \"v0.2.173\"\n}\n"; }
    fetch_latest_version_api
')
check_eq "fetch_latest_version_api: parses tag_name JSON" "0.2.173" "$got_api_ok"

# shellcheck disable=SC2016
got_api_403=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    has_cmd() { [ "$1" = "curl" ]; }
    curl() { printf "{\"message\":\"API rate limit exceeded\"}\n"; return 22; }
    fetch_latest_version_api
')
api_403_rc=$?
check_eq "fetch_latest_version_api: exits 0 cleanly on 403 rate limit" "0" "$api_403_rc"
check_eq "fetch_latest_version_api: returns empty cleanly on 403 rate limit" "" "$got_api_403"

# get_latest_version prefers redirect and does not call API when redirect succeeds.
# shellcheck disable=SC2016
got_redirect=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    has_cmd() { [ "$1" = "curl" ]; }
    fetch_latest_version_redirect() { echo "0.2.174"; }
    fetch_latest_version_api() { echo "SHOULD_NOT_CALL"; return 1; }
    get_latest_version
')
check_eq "get_latest_version: prefers redirect over API" "0.2.174" "$got_redirect"

# get_latest_version falls back to API when redirect returns empty.
# shellcheck disable=SC2016
got_fallback=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    has_cmd() { [ "$1" = "curl" ]; }
    fetch_latest_version_redirect() { return 0; }
    fetch_latest_version_api() { echo "0.2.173"; }
    get_latest_version
')
check_eq "get_latest_version: falls back to API when redirect empty" "0.2.173" "$got_fallback"

# get_latest_version fails closed when both redirect and API fail, or no fetcher exists.
# shellcheck disable=SC2016
check_eq "get_latest_version: fails closed when redirect and API both empty" "1" \
    "$(run_lib_status 'has_cmd() { [ "$1" = "curl" ]; }; fetch_latest_version_redirect() { return 0; }; fetch_latest_version_api() { return 0; }; get_latest_version')"
check_eq "get_latest_version: fails closed when neither curl nor wget exists" "1" \
    "$(run_lib_status 'has_cmd() { return 1; }; get_latest_version')"

# ── linux_service_is_active ────────────────────────────────────────────────

# shellcheck disable=SC2016
check_eq "linux_service_is_active: system calls systemctl is-active --quiet freenet" "0" \
    "$(run_lib_status 'has_cmd() { [ "$1" = "systemctl" ]; }; systemctl() { [ "$*" = "is-active --quiet freenet" ]; }; linux_service_is_active system')"
# shellcheck disable=SC2016
check_eq "linux_service_is_active: user calls systemctl --user is-active --quiet freenet" "0" \
    "$(run_lib_status 'has_cmd() { [ "$1" = "systemctl" ]; }; systemctl() { [ "$*" = "--user is-active --quiet freenet" ]; }; linux_service_is_active user')"
check_eq "linux_service_is_active: returns 1 when systemctl missing" "1" \
    "$(run_lib_status 'has_cmd() { return 1; }; linux_service_is_active system')"
# shellcheck disable=SC2016
check_eq "linux_service_is_active: returns non-zero when unit inactive" "3" \
    "$(run_lib_status 'has_cmd() { [ "$1" = "systemctl" ]; }; systemctl() { return 3; }; linux_service_is_active system')"

# ── decide_linux_service_start_action ──────────────────────────────────────

start_dec() {
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
        . "$INSTALL"
        decide_linux_service_start_action "$1" "$2"
    ' _ "$1" "$2"
}
check_eq "start_action: fresh install (inactive) -> start"     "start"   "$(start_dec 0 0)"
check_eq "start_action: new unit, already active -> restart"   "restart" "$(start_dec 0 1)"
check_eq "start_action: upgrade (was active) -> restart"       "restart" "$(start_dec 1 1)"
check_eq "start_action: upgrade (was stopped) -> none"         "none"    "$(start_dec 1 0)"

# ── setup_service: auto-start, upgrade restart, and freenet:// registration ─

SVC_LOG="$TEST_TMP/svc-calls.log"
FAKE_SVC_BIN="$TEST_TMP/fake-svc-freenet"
cat > "$FAKE_SVC_BIN" <<'EOF'
#!/bin/sh
printf 'BIN:%s\n' "$*" >> "$SVC_LOG"
if [ "${FAKE_INSTALL_SYS_FAIL:-0}" = "1" ] && [ "$2" = "install" ] && [ "${3:-}" = "--system" ]; then
    exit 1
fi
if [ "${FAKE_REG_FAIL:-0}" = "1" ] && [ "$2" = "url-handler" ]; then
    exit 1
fi
if [ "${FAKE_OLD_BIN:-0}" = "1" ] && [ "$2" = "url-handler" ] && [ "${4:-}" = "--respect-opt-out" ]; then
    echo "error: unexpected argument '--respect-opt-out' found" >&2
    exit 2
fi
if [ "${FAKE_START_FAIL:-0}" = "1" ] && { [ "$2" = "start" ] || [ "$2" = "restart" ]; }; then
    exit 1
fi
exit 0
EOF
chmod +x "$FAKE_SVC_BIN"

run_setup_scenario() {
    overrides=$1
    sys_active=$2
    usr_active=$3
    : > "$SVC_LOG"
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SVC_LOG="$SVC_LOG" FAKE_SVC_BIN="$FAKE_SVC_BIN" sh -eu -c '
        . "$INSTALL"
        os="linux"
        selinux_active() { return 1; }
        # These scenarios exercise the systemd paths; a host without systemd
        # has its own tests below (#5125).
        systemd_running() { return 0; }
        sudo() {
            printf "SUDO:%s\n" "$*" >> "$SVC_LOG"
            if [ "$1" = "-H" ] && [ "$2" = "-u" ]; then
                shift 3
            fi
            if [ "${1:-}" = "--" ]; then
                shift
            fi
            "$@"
        }
        '"$overrides"'
        setup_service "$FAKE_SVC_BIN" 0 "'"$sys_active"'" "'"$usr_active"'"
        '"${4:-}"'
    ' >/dev/null 2>&1
    rc=$?
    if [ "$rc" -ne 0 ]; then
        printf 'EXIT:%s\n' "$rc" >> "$SVC_LOG"
    fi
    cat "$SVC_LOG"
}

# 1. Fresh system service on desktop (xdg-open present): install, register url-handler as normal user, start
# shellcheck disable=SC2016
calls=$(run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
' 0 0)
expected=$(printf 'SUDO:-- %s service install --system\nBIN:service install --system\nBIN:service url-handler register --respect-opt-out\nSUDO:-- %s service start --system\nBIN:service start --system' "$FAKE_SVC_BIN" "$FAKE_SVC_BIN")
check_eq "setup_service: fresh system desktop installs, registers url-handler, starts" "$expected" "$calls"

# 2. Fresh system service on headless server (no xdg-open): skips url-handler, still starts
# shellcheck disable=SC2016
calls=$(run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }
' 0 0)
expected=$(printf 'SUDO:-- %s service install --system\nBIN:service install --system\nSUDO:-- %s service start --system\nBIN:service start --system' "$FAKE_SVC_BIN" "$FAKE_SVC_BIN")
check_eq "setup_service: fresh system headless skips url-handler and starts" "$expected" "$calls"

# 3. Upgrade of ACTIVE system service: refreshes unit and restarts
# shellcheck disable=SC2016
calls=$(run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 0; }
    has_user_unit() { return 1; }
    existing_system_unit_user() { echo "alice"; }
    should_refresh_system_unit() { echo "refresh"; }
    has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }
' 1 0)
expected=$(printf 'SUDO:-- %s service install --system\nBIN:service install --system\nSUDO:-- %s service restart --system\nBIN:service restart --system' "$FAKE_SVC_BIN" "$FAKE_SVC_BIN")
check_eq "setup_service: upgrade active system service restarts" "$expected" "$calls"

# 3b. ACTIVE system service without a unit file (deleted while it ran, say):
# `start` would do nothing to it.
# shellcheck disable=SC2016
calls=$(run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }
' 1 0)
check_eq "setup_service: active system service without a unit file restarts" "$expected" "$calls"

# 4. Upgrade of STOPPED system service: refreshes unit and leaves stopped
# shellcheck disable=SC2016
calls=$(run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 0; }
    has_user_unit() { return 1; }
    existing_system_unit_user() { echo "alice"; }
    should_refresh_system_unit() { echo "refresh"; }
    has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }
' 0 0)
expected=$(printf 'SUDO:-- %s service install --system\nBIN:service install --system' "$FAKE_SVC_BIN")
check_eq "setup_service: upgrade stopped system service stays stopped" "$expected" "$calls"

# 5. Upgrade of system service owned by DIFFERENT user: touches nothing (and exits 0)
# shellcheck disable=SC2016
calls=$(run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 0; }
    has_user_unit() { return 1; }
    existing_system_unit_user() { echo "alice"; }
    existing_system_unit_binary() { echo "$FAKE_SVC_BIN"; }
    should_refresh_system_unit() { echo "skip"; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
' 1 0)
check_eq "setup_service: different-user system unit is never restarted or touched" "" "$calls"

# 6. Fresh user service: installs and starts
# shellcheck disable=SC2016
calls=$(run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 1; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { return 1; }
' 0 0)
expected=$(printf 'BIN:service install\nBIN:service start')
check_eq "setup_service: fresh user service installs and starts" "$expected" "$calls"

# 7. Upgrade of ACTIVE user service: installs and restarts
# shellcheck disable=SC2016
calls=$(run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 1; }
    has_system_unit() { return 1; }
    has_user_unit() { return 0; }
    has_cmd() { return 1; }
' 0 1)
expected=$(printf 'BIN:service install\nBIN:service restart')
check_eq "setup_service: upgrade active user service restarts" "$expected" "$calls"

# 8. Upgrade of STOPPED user service: installs and stays stopped
# shellcheck disable=SC2016
calls=$(run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 1; }
    has_system_unit() { return 1; }
    has_user_unit() { return 0; }
    has_cmd() { return 1; }
' 0 0)
expected=$(printf 'BIN:service install')
check_eq "setup_service: upgrade stopped user service stays stopped" "$expected" "$calls"

# 9a. User start failure: attempts start, warns, prints manual start hint, exits 0
: > "$SVC_LOG"
# shellcheck disable=SC2016
start_fail_out=$(FAKE_START_FAIL=1 FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SVC_LOG="$SVC_LOG" FAKE_SVC_BIN="$FAKE_SVC_BIN" sh -eu -c '
    . "$INSTALL"
    os="linux"
    selinux_active() { return 1; }
    systemd_running() { return 0; }
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 1; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { return 1; }
    setup_service "$FAKE_SVC_BIN" 0 0 0
' 2>&1)
start_fail_rc=$?
check_eq "setup_service: user start failure exits 0" "0" "$start_fail_rc"
check_eq "setup_service: user start failure actually attempted service start" \
    "$(printf 'BIN:service install\nBIN:service start')" "$(cat "$SVC_LOG")"
case "$start_fail_out" in
    *"Could not start the user service automatically."*"freenet service start"*)
        pass "setup_service: user start failure prints warning and manual start hint"
        ;;
    *)
        fail "setup_service: user start failure prints warning and manual start hint" "output was: $start_fail_out"
        ;;
esac

# 9b. System restart failure: attempts restart, warns, prints restart (not start) hint
: > "$SVC_LOG"
# shellcheck disable=SC2016
restart_fail_out=$(FAKE_START_FAIL=1 FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SVC_LOG="$SVC_LOG" FAKE_SVC_BIN="$FAKE_SVC_BIN" sh -eu -c '
    . "$INSTALL"
    os="linux"
    selinux_active() { return 1; }
    systemd_running() { return 0; }
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 0; }
    has_user_unit() { return 1; }
    existing_system_unit_user() { echo "alice"; }
    should_refresh_system_unit() { echo "refresh"; }
    has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }
    sudo() { if [ "${1:-}" = "--" ]; then shift; fi; "$@"; }
    setup_service "$FAKE_SVC_BIN" 0 1 0
' 2>&1)
restart_fail_rc=$?
check_eq "setup_service: system restart failure exits 0" "0" "$restart_fail_rc"
case "$restart_fail_out" in
    *"Could not restart the system service automatically."*"service restart --system"*"systemctl restart freenet"*)
        pass "setup_service: system restart failure prints restart hint"
        ;;
    *)
        fail "setup_service: system restart failure prints restart hint" "output was: $restart_fail_out"
        ;;
esac

# 9c. freenet_running after setup_service: 1 only when a start or restart
# succeeded, so the closing block never claims a service started that did not.
flag_after_setup() {
    fail_start=$1
    overrides=$2
    sys_active=$3
    usr_active=$4
    : > "$SVC_LOG"
    # shellcheck disable=SC2016
    FAKE_START_FAIL=$fail_start FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SVC_LOG="$SVC_LOG" FAKE_SVC_BIN="$FAKE_SVC_BIN" sh -eu -c '
        . "$INSTALL"
        os="linux"
        selinux_active() { return 1; }
        systemd_running() { return 0; }
        sudo() { if [ "${1:-}" = "--" ]; then shift; fi; "$@"; }
        '"$overrides"'
        freenet_running=0
        setup_service "$FAKE_SVC_BIN" 0 '"$sys_active"' '"$usr_active"' >/dev/null 2>&1
        printf "%s" "$freenet_running"
    '
}
user_fresh='is_root() { return 1; }; sudo_noninteractive_ok() { return 1; }; has_system_unit() { return 1; }; has_user_unit() { return 1; }; has_cmd() { return 1; }'
user_existing='is_root() { return 1; }; sudo_noninteractive_ok() { return 1; }; has_system_unit() { return 1; }; has_user_unit() { return 0; }; has_cmd() { return 1; }'
# shellcheck disable=SC2016
system_existing='is_root() { return 1; }; sudo_noninteractive_ok() { return 0; }; has_system_unit() { return 0; }; has_user_unit() { return 1; }; existing_system_unit_user() { echo "alice"; }; should_refresh_system_unit() { echo "refresh"; }; has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }'
check_eq "freenet_running: user service started" "1" "$(flag_after_setup 0 "$user_fresh" 0 0)"
check_eq "freenet_running: user service start failed" "0" "$(flag_after_setup 1 "$user_fresh" 0 0)"
check_eq "freenet_running: stopped user service left stopped (action none)" "0" "$(flag_after_setup 0 "$user_existing" 0 0)"
check_eq "freenet_running: system service restarted" "1" "$(flag_after_setup 0 "$system_existing" 1 0)"
check_eq "freenet_running: system service restart failed" "0" "$(flag_after_setup 1 "$system_existing" 1 0)"

# 10. Root install with SUDO_USER: full sequence (install, url-handler as SUDO_USER, start)
# shellcheck disable=SC2016
calls=$(SUDO_USER=alice run_setup_scenario '
    is_root() { return 0; }
    sudo_noninteractive_ok() { return 1; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
    sudo() {
        printf "SUDO:%s\n" "$*" >> "$SVC_LOG"
        if [ "$1" = "-H" ] && [ "$2" = "-u" ]; then
            shift 3
        fi
        if [ "${1:-}" = "--" ]; then
            shift
        fi
        "$@"
    }
' 0 0)
expected_tail=$(printf 'BIN:service install --system\nSUDO:-H -u alice -- %s service url-handler register --respect-opt-out\nBIN:service url-handler register --respect-opt-out\nBIN:service start --system' "$FAKE_SVC_BIN")
case "$calls" in
    *"$expected_tail")
        pass "setup_service: root install installs, registers url-handler as SUDO_USER, and starts"
        ;;
    *)
        fail "setup_service: root install installs, registers url-handler as SUDO_USER, and starts" "calls were: $calls"
        ;;
esac

# 11. url-handler failure is non-fatal and still starts the service
# shellcheck disable=SC2016
calls=$(FAKE_REG_FAIL=1 run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
' 0 0)
expected=$(printf 'SUDO:-- %s service install --system\nBIN:service install --system\nBIN:service url-handler register --respect-opt-out\nSUDO:-- %s service start --system\nBIN:service start --system' "$FAKE_SVC_BIN" "$FAKE_SVC_BIN")
check_eq "setup_service: url-handler failure does not block service start" "$expected" "$calls"

# 12. Pre-#6714 binary fallback: registers when not opted out, skips when opted out
OLD_HOME="$TEST_TMP/old-bin-home"
mkdir -p "$OLD_HOME/.local/share/freenet"
# shellcheck disable=SC2016
calls=$(HOME="$OLD_HOME" XDG_DATA_HOME="" FAKE_OLD_BIN=1 run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
' 0 0)
expected=$(printf 'SUDO:-- %s service install --system\nBIN:service install --system\nBIN:service url-handler register --respect-opt-out\nBIN:service url-handler register\nSUDO:-- %s service start --system\nBIN:service start --system' "$FAKE_SVC_BIN" "$FAKE_SVC_BIN")
check_eq "setup_service: pre-#6714 binary falls back to register when not opted out" "$expected" "$calls"

: > "$OLD_HOME/.local/share/freenet/.url-handler-opt-out"
# shellcheck disable=SC2016
calls=$(HOME="$OLD_HOME" XDG_DATA_HOME="" FAKE_OLD_BIN=1 run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
' 0 0)
expected=$(printf 'SUDO:-- %s service install --system\nBIN:service install --system\nBIN:service url-handler register --respect-opt-out\nSUDO:-- %s service start --system\nBIN:service start --system' "$FAKE_SVC_BIN" "$FAKE_SVC_BIN")
check_eq "setup_service: pre-#6714 binary honors .url-handler-opt-out marker" "$expected" "$calls"

# 12b. Root (SUDO_USER) pre-#6714 binary fallback: checks opt-out as SUDO_USER and registers
# shellcheck disable=SC2016
calls=$(SUDO_USER=alice FAKE_OLD_BIN=1 run_setup_scenario '
    is_root() { return 0; }
    sudo_noninteractive_ok() { return 1; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
    sudo() {
        printf "SUDO:%s\n" "$*" >> "$SVC_LOG"
        if [ "$1" = "-H" ] && [ "$2" = "-u" ]; then
            shift 3
        fi
        if [ "${1:-}" = "--" ]; then
            shift
        fi
        if [ "$1" = "sh" ]; then
            # Simulate no opt-out marker in SUDO_USER home
            return 1
        fi
        "$@"
    }
' 0 0)
case "$calls" in
    *"SUDO:-H -u alice -- $FAKE_SVC_BIN service url-handler register --respect-opt-out"*"SUDO:-H -u alice -- $FAKE_SVC_BIN service url-handler register"*"BIN:service start --system"*)
        pass "setup_service: root pre-#6714 binary falls back to register as SUDO_USER"
        ;;
    *)
        fail "setup_service: root pre-#6714 binary falls back to register as SUDO_USER" "calls were: $calls"
        ;;
esac

# 12c. The same two after `curl | doas sh`: as the doas user, through su, without sudo
for old_bin in "" 1; do
    # shellcheck disable=SC2016
    calls=$(DOAS_USER=alice FAKE_OLD_BIN="$old_bin" run_setup_scenario '
        is_root() { return 0; }
        has_system_unit() { return 1; }
        has_user_unit() { return 1; }
        has_cmd() { [ "$1" = xdg-open ]; }
        sudo() { echo "SUDO:$*" >> "$SVC_LOG"; return 127; }
        su() {
            [ "$1 $2 $3 $4 $5 $6 $7" = "-s /bin/sh -c \"\$@\" -- alice sh" ] || return 1
            shift 7
            echo "SU:$*" >> "$SVC_LOG"
            # No opt-out marker in the home of the doas user.
            [ "$1" != sh ] || return 1
            "$@"
        }
        note_doas_user
    ' 0 0 | grep -v '^SU:test\|^SU:sh -c')
    if [ -n "$old_bin" ]; then
        old_calls=$(printf '\nSU:%s service url-handler register\nBIN:service url-handler register' "$FAKE_SVC_BIN")
    else
        old_calls=""
    fi
    expected=$(printf 'BIN:service install --system\nSU:%s service url-handler register --respect-opt-out\nBIN:service url-handler register --respect-opt-out%s\nBIN:service start --system' "$FAKE_SVC_BIN" "$old_calls")
    check_eq "setup_service: doas install registers url-handler as the doas user (old binary: ${old_bin:-0})" "$expected" "$calls"
done

# 13. Fresh non-root sudo install failure falls back to user service and starts it
# shellcheck disable=SC2016
calls=$(FAKE_INSTALL_SYS_FAIL=1 run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
' 0 0)
expected=$(printf 'SUDO:-- %s service install --system\nBIN:service install --system\nBIN:service install\nBIN:service start' "$FAKE_SVC_BIN")
check_eq "setup_service: fresh sudo install failure falls back to user service and starts" "$expected" "$calls"

# 14. Existing system unit sudo refresh failure must NOT fall back to user or restart
# shellcheck disable=SC2016
calls=$(FAKE_INSTALL_SYS_FAIL=1 run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 0; }
    has_user_unit() { return 1; }
    existing_system_unit_user() { echo "alice"; }
    should_refresh_system_unit() { echo "refresh"; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
' 1 0)
expected=$(printf 'SUDO:-- %s service install --system\nBIN:service install --system' "$FAKE_SVC_BIN")
check_eq "setup_service: existing system unit sudo failure does not fall back or restart" "$expected" "$calls"
# The existing SYSTEM service is kept, so the closing text must say uninstall
# needs sudo.
# shellcheck disable=SC2016
calls=$(FAKE_INSTALL_SYS_FAIL=1 run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 0; }
    has_user_unit() { return 1; }
    existing_system_unit_user() { echo "alice"; }
    should_refresh_system_unit() { echo "refresh"; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
' 1 0 'printf "MODE:%s\n" "$installed_service_mode" >> "$SVC_LOG"')
case "$calls" in
    *"MODE:system"*) pass "setup_service: existing system unit sudo failure records system mode" ;;
    *) fail "setup_service: existing system unit sudo failure records system mode" "got: $calls" ;;
esac
# A failed fresh system install falls back to a USER service.
# shellcheck disable=SC2016
calls=$(FAKE_INSTALL_SYS_FAIL=1 run_setup_scenario '
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo|xdg-open) return 0 ;; *) return 1 ;; esac; }
' 0 0 'printf "MODE:%s\n" "$installed_service_mode" >> "$SVC_LOG"')
case "$calls" in
    *"MODE:user"*) pass "setup_service: sudo failure fallback records user mode" ;;
    *) fail "setup_service: sudo failure fallback records user mode" "got: $calls" ;;
esac

# 15. configure_telemetry: y -> true, default/empty -> false, piped stdin preserved, already-prompted skipped, env override
run_tel_scenario() {
    input=$1
    src=$2
    tty_ok=$3
    env_val=$4
    already_prompted=${5:-0}
    stubs=${6:-:}
    log_file=$(mktemp)
    (
        FREENET_INSTALL_SH_LIB=1
        # shellcheck source=scripts/install.sh
        . "$INSTALL"
        is_root() { return 1; }
        info() { :; }
        warn() { :; }
        if [ -n "$env_val" ]; then
            # shellcheck disable=SC2030
            FREENET_TELEMETRY_ENABLED="$env_val"
            export FREENET_TELEMETRY_ENABLED
        else
            unset FREENET_TELEMETRY_ENABLED
        fi
        fake_bin=$(mktemp)
        if [ "$already_prompted" = "1" ]; then
            # shellcheck disable=SC2016
            printf '#!/bin/sh\nif [ "$2" = "--check-prompted" ]; then exit 0; fi\necho "$*" >> "%s"\n' "$log_file" > "$fake_bin"
        else
            # shellcheck disable=SC2016
            printf '#!/bin/sh\nif [ "$2" = "--check-prompted" ]; then exit 1; fi\necho "$*" >> "%s"\n' "$log_file" > "$fake_bin"
        fi
        chmod +x "$fake_bin"
        eval "$stubs"
        printf '%s' "$input" | configure_telemetry "$fake_bin" "$src" "$tty_ok" >/dev/null
        rm -f "$fake_bin"
    )
    cat "$log_file"
    rm -f "$log_file"
}
check_eq "configure_telemetry: y enables on TTY" "set-telemetry-preference --enabled=true" "$(run_tel_scenario "y
" "stdin" "1" "")"
check_eq "configure_telemetry: empty defaults to false on TTY" "set-telemetry-preference --enabled=false" "$(run_tel_scenario "
" "stdin" "1" "")"
check_eq "configure_telemetry: non-interactive skips persisting" "" "$(run_tel_scenario "" "" "0" "")"
check_eq "configure_telemetry: piped stdin (has_tty=0) skips prompt" "" "$(run_tel_scenario "n
" "stdin" "0" "")"
check_eq "configure_telemetry: already prompted skips re-prompt" "" "$(run_tel_scenario "
" "stdin" "1" "" "1")"
check_eq "configure_telemetry: env true enables without prompt" "set-telemetry-preference --enabled=true" "$(run_tel_scenario "" "" "0" "true")"
check_eq "configure_telemetry: env false disables without prompt" "set-telemetry-preference --enabled=false" "$(run_tel_scenario "" "" "0" "false")"
# `curl | sudo sh` (or doas): the answer is the user's, so it is saved as that user.
# If that user cannot run the binary, it could not be saved: ask nothing, because
# the run that the installer advises instead asks.
# shellcheck disable=SC2016
{
    check_eq "configure_telemetry (sudo sh): saves the answer as the sudo user" "set-telemetry-preference --enabled=true" "$(run_tel_scenario "y
" "stdin" "1" "" "" 'SUDO_USER=alice; is_root() { return 0; }
        sudo() { while [ "$1" != alice ]; do shift; done; shift; [ "$1" != -- ] || shift; "$@"; }')"
    check_eq "configure_telemetry (sudo sh, user cannot run the binary): does not ask" "" "$(run_tel_scenario "y
" "stdin" "1" "" "" 'SUDO_USER=alice; is_root() { return 0; }
        sudo() { case "$*" in *"test -x"*) ;; *) echo "sudo $*" >> "$log_file" ;; esac; return 1; }')"
    # doas may not let root run a command as another user; su always does. The `--`
    # stops su from reading the command's options as its own.
    check_eq "configure_telemetry (doas sh): saves the answer as the doas user, with su" \
        '-s /bin/sh -c "$@" -- alice sh BIN set-telemetry-preference --enabled=true' \
        "$(run_tel_scenario "y
" "stdin" "1" "" "" 'DOAS_USER=alice; is_root() { return 0; }; note_doas_user
        su() { case "$*" in *" test -x "*) return 0 ;; *--check-prompted) return 1 ;; esac; echo "$*" >> "$log_file"; }' | sed 's| sh /[^ ]* | sh BIN |')"
    check_eq "configure_telemetry (doas sh): does not ask the doas user twice" "" "$(run_tel_scenario "y
" "stdin" "1" "" "" 'DOAS_USER=alice; is_root() { return 0; }; note_doas_user
        su() { case "$*" in *" test -x "*|*--check-prompted) return 0 ;; esac; echo "$*" >> "$log_file"; }')"
}

# 16. Piped `printf "n\n" | ...` must NOT lose its `n` to configure_telemetry; service prompt must still see `n`
piped_svc_answer=$(
    (
        FREENET_INSTALL_SH_LIB=1
        # shellcheck source=scripts/install.sh
        . "$INSTALL"
        is_root() { return 1; }
        info() { :; }
        warn() { :; }
        unset FREENET_TELEMETRY_ENABLED
        fake_bin=$(mktemp)
        printf '#!/bin/sh\nexit 1\n' > "$fake_bin"
        chmod +x "$fake_bin"
        printf 'n\n' | {
            configure_telemetry "$fake_bin" "stdin" "0" >/dev/null
            read -r svc_reply || svc_reply=""
            printf '%s' "$svc_reply"
        }
        rm -f "$fake_bin"
    )
)
check_eq "piped n reaches service prompt untouched when has_tty=0" "n" "$piped_svc_answer"

# ── Linux without systemd (Void/runit, Alpine/OpenRC, Devuan): #5125 ──────
# `freenet service install` only knows systemd on Linux. Before this check the
# installer offered a service anyway, the install failed, and the user got a
# generic "Service installation failed" with nothing saying why. The installer
# now detects the missing systemd up front, names the init system it found,
# and shows how to run the node by hand.

# Build a fake filesystem root containing the given marker paths.
#   $1: root name, rest: "d:<path>" (directory) or "f:<path>" (file)
make_init_root() {
    r="$TEST_TMP/initroot-$1"
    shift
    mkdir -p "$r"
    for m in "$@"; do
        case "$m" in
            d:*) mkdir -p "$r/${m#d:}" ;;
            f:*) mkdir -p "$r/$(dirname "${m#f:}")"; : > "$r/${m#f:}" ;;
        esac
    done
    printf '%s\n' "$r"
}

detect_init_in() {
    # shellcheck disable=SC2016
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; detect_init_system "$1"' _ "$1"
}

check_eq "detect_init_system: systemd" "systemd" \
    "$(detect_init_in "$(make_init_root systemd d:run/systemd/system f:etc/inittab)")"
check_eq "detect_init_system: runit (Void)" "runit" \
    "$(detect_init_in "$(make_init_root runit d:run/runit d:etc/runit/runsvdir)")"
check_eq "detect_init_system: runit package installed but not running is not runit" "sysvinit" \
    "$(detect_init_in "$(make_init_root runit-pkg d:etc/runit/runsvdir f:etc/inittab)")"
check_eq "detect_init_system: OpenRC (Alpine) wins over its inittab" "openrc" \
    "$(detect_init_in "$(make_init_root openrc d:run/openrc f:etc/inittab)")"
check_eq "detect_init_system: s6" "s6" \
    "$(detect_init_in "$(make_init_root s6 d:run/s6-rc)")"
check_eq "detect_init_system: dinit" "dinit" \
    "$(detect_init_in "$(make_init_root dinit f:run/dinitctl)")"
check_eq "detect_init_system: dinit package installed but not running is not dinit" "sysvinit" \
    "$(detect_init_in "$(make_init_root dinit-pkg d:etc/dinit.d f:etc/inittab)")"
check_eq "detect_init_system: sysvinit (Devuan)" "sysvinit" \
    "$(detect_init_in "$(make_init_root sysv f:etc/inittab)")"
check_eq "detect_init_system: nothing recognisable is unknown" "unknown" \
    "$(detect_init_in "$(make_init_root empty)")"

# systemd_running needs BOTH systemctl and a booted systemd: a container or a
# Devuan box can have systemctl installed without systemd as PID 1.
systemd_running_in() {
    # $1: fake root, $2: "1" if systemctl is on PATH
    # shellcheck disable=SC2016
    FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" HAVE_SYSTEMCTL="$2" sh -c '
        . "$INSTALL"
        has_cmd() { [ "$1" = systemctl ] && [ "$HAVE_SYSTEMCTL" = 1 ]; }
        if systemd_running "$1"; then echo yes; else echo no; fi
    ' _ "$1"
}
SD_ROOT=$(make_init_root sd-booted d:run/systemd/system)
NOSD_ROOT=$(make_init_root sd-absent d:run/runit)
check_eq "systemd_running: booted systemd with systemctl" "yes" "$(systemd_running_in "$SD_ROOT" 1)"
check_eq "systemd_running: systemctl present but systemd not booted" "no" "$(systemd_running_in "$NOSD_ROOT" 1)"
check_eq "systemd_running: booted marker but no systemctl" "no" "$(systemd_running_in "$SD_ROOT" 0)"

# setup_service on an s6 host (unsupported init): never calls `service install`
# (which can only fail there), and prints the detected init system plus how to run by hand.
NOSD_LOG="$TEST_TMP/nosd-calls.log"
: > "$NOSD_LOG"
# shellcheck disable=SC2016
nosd_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SVC_LOG="$NOSD_LOG" FAKE_SVC_BIN="$FAKE_SVC_BIN" sh -eu -c '
    . "$INSTALL"
    os="linux"
    systemd_running() { return 1; }
    detect_init_system() { echo s6; }
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }
    sudo() { printf "SUDO:%s\n" "$*" >> "$SVC_LOG"; }
    setup_service "$FAKE_SVC_BIN" 0 0 0
    echo "RC:$?"
' 2>&1)
check_eq "setup_service (no systemd): runs no service or sudo command" "" "$(cat "$NOSD_LOG")"
case "$nosd_out" in
    *"RC:0"*) pass "setup_service (no systemd): returns success under set -eu" ;;
    *) fail "setup_service (no systemd): returns success under set -eu" "got: $nosd_out" ;;
esac
case "$nosd_out" in
    *"does not use systemd (init system looks like: s6)"*) pass "setup_service (no systemd): names the detected init system" ;;
    *) fail "setup_service (no systemd): names the detected init system" "got: $nosd_out" ;;
esac
case "$nosd_out" in
    *"supports systemd, runit and OpenRC on Linux"*) pass "setup_service (no systemd): names systemd, runit and OpenRC as supported" ;;
    *) fail "setup_service (no systemd): names systemd, runit and OpenRC as supported" "got: $nosd_out" ;;
esac
case "$nosd_out" in
    *"FREENET_SUPERVISED=1 $FAKE_SVC_BIN network; s=\$?"*"0|43) break"*"47) FREENET_POST_STOP_EXIT_CODE= $FAKE_SVC_BIN update --quiet || break"*"*) FREENET_POST_STOP_EXIT_CODE=\$s $FAKE_SVC_BIN update --quiet"*) pass "setup_service (no systemd): shows how to run and update the node by hand" ;;
    *) fail "setup_service (no systemd): shows how to run and update the node by hand" "got: $nosd_out" ;;
esac
case "$nosd_out" in
    *"issues/5125"*) pass "setup_service (no systemd): links the tracking issue" ;;
    *) fail "setup_service (no systemd): links the tracking issue" "got: $nosd_out" ;;
esac

# On runit (Void), `freenet service install --system` writes a runit service
# that restarts and updates the node, so the installer points there instead of
# the hand-run loop. It still runs nothing itself (the install needs root), and
# prints the full path because sudo's PATH usually lacks ~/.local/bin.
: > "$NOSD_LOG"
# shellcheck disable=SC2016
runit_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SVC_LOG="$NOSD_LOG" FAKE_SVC_BIN="$FAKE_SVC_BIN" sh -eu -c '
    . "$INSTALL"
    os="linux"
    systemd_running() { return 1; }
    detect_init_system() { echo runit; }
    has_runit_service() { return 1; }
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }
    sudo() { printf "SUDO:%s\n" "$*" >> "$SVC_LOG"; }
    setup_service "$FAKE_SVC_BIN" 0 0 0
    echo "RC:$?"
' 2>&1)
check_eq "setup_service (runit): runs no service or sudo command" "" "$(cat "$NOSD_LOG")"
case "$runit_out" in
    *"RC:0"*) pass "setup_service (runit): returns success under set -eu" ;;
    *) fail "setup_service (runit): returns success under set -eu" "got: $runit_out" ;;
esac
case "$runit_out" in
    *"uses runit, not systemd"*"sudo $FAKE_SVC_BIN service install --system"*) pass "setup_service (runit): prints the runit service install command" ;;
    *) fail "setup_service (runit): prints the runit service install command" "got: $runit_out" ;;
esac
case "$runit_out" in
    *"while :; do"*|*"issues/5125"*) fail "setup_service (runit): no hand-run loop or tracking issue" "got: $runit_out" ;;
    *) pass "setup_service (runit): no hand-run loop or tracking issue" ;;
esac

# Re-running the installer on a runit host whose service is already installed
# (an upgrade) must not claim the node is unsupervised; it says how to restart
# onto the new version instead.
# shellcheck disable=SC2016
runit_up_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
    . "$INSTALL"
    has_runit_service() { return 0; }
    warn_no_systemd /opt/fn/freenet runit
' 2>&1)
case "$runit_up_out" in
    *"NOT running"*|*"service install"*) fail "warn_no_systemd (runit, installed): no install advice" "got: $runit_up_out" ;;
    *"sudo /opt/fn/freenet service restart"*) pass "warn_no_systemd (runit, installed): says how to restart" ;;
    *) fail "warn_no_systemd (runit, installed): says how to restart" "got: $runit_up_out" ;;
esac
# The runit service is system-wide, so the closing hints must say uninstalling
# needs sudo (print_closing_hints "system"), not "Do NOT prefix with sudo".
# shellcheck disable=SC2016
runit_mode=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
    . "$INSTALL"
    has_runit_service() { return 0; }
    installed_service_mode=""
    warn_no_systemd /opt/fn/freenet runit >/dev/null 2>&1
    echo "$installed_service_mode"
')
check_eq "warn_no_systemd (runit, installed): records a system service for the closing hints" "system" "$runit_mode"
# Both runit sudo hints quote a path with spaces, like every other sudo hint.
# shellcheck disable=SC2016
runit_sp_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
    . "$INSTALL"
    is_root() { return 1; }
    has_runit_service() { return 0; }
    warn_no_systemd "/opt/My Apps/freenet" runit
    has_runit_service() { return 1; }
    warn_no_systemd "/opt/My Apps/freenet" runit
' 2>&1)
case "$runit_sp_out" in
    *"  sudo '/opt/My Apps/freenet' service restart"*"  sudo '/opt/My Apps/freenet' service install --system"*) pass "warn_no_systemd (runit): quotes a path with spaces in the sudo hints" ;;
    *) fail "warn_no_systemd (runit): quotes a path with spaces in the sudo hints" "got: $runit_sp_out" ;;
esac
RUNIT_SVC_ROOT=$(make_init_root runit-svc f:etc/sv/freenet/run)
ARTIX_SVC_ROOT=$(make_init_root artix-svc f:etc/runit/sv/freenet/run)
NO_SVC_ROOT=$(make_init_root runit-nosvc d:etc/sv/other)
for case_root in "$RUNIT_SVC_ROOT:yes" "$ARTIX_SVC_ROOT:yes" "$NO_SVC_ROOT:no"; do
    # shellcheck disable=SC2016
    got=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; if has_runit_service "$1"; then echo yes; else echo no; fi' _ "${case_root%:*}")
    check_eq "has_runit_service: ${case_root%:*}" "${case_root##*:}" "$got"
done

# On OpenRC (Alpine, Gentoo, Artix with OpenRC), `freenet service install --system`
# writes an OpenRC service that supervises, restarts and updates the node, so
# the installer points there instead of the hand-run loop.
: > "$NOSD_LOG"
# shellcheck disable=SC2016
openrc_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SVC_LOG="$NOSD_LOG" FAKE_SVC_BIN="$FAKE_SVC_BIN" sh -eu -c '
    . "$INSTALL"
    os="linux"
    systemd_running() { return 1; }
    detect_init_system() { echo openrc; }
    has_openrc_service() { return 1; }
    is_root() { return 1; }
    sudo_noninteractive_ok() { return 0; }
    has_system_unit() { return 1; }
    has_user_unit() { return 1; }
    has_cmd() { case "$1" in sudo) return 0 ;; *) return 1 ;; esac; }
    sudo() { printf "SUDO:%s\n" "$*" >> "$SVC_LOG"; }
    setup_service "$FAKE_SVC_BIN" 0 0 0
    echo "RC:$?"
' 2>&1)
check_eq "setup_service (openrc): runs no service or sudo command" "" "$(cat "$NOSD_LOG")"
case "$openrc_out" in
    *"RC:0"*) pass "setup_service (openrc): returns success under set -eu" ;;
    *) fail "setup_service (openrc): returns success under set -eu" "got: $openrc_out" ;;
esac
case "$openrc_out" in
    *"uses OpenRC, not systemd"*"sudo $FAKE_SVC_BIN service install --system"*) pass "setup_service (openrc): prints the OpenRC service install command" ;;
    *) fail "setup_service (openrc): prints the OpenRC service install command" "got: $openrc_out" ;;
esac
case "$openrc_out" in
    *"while :; do"*|*"issues/5125"*) fail "setup_service (openrc): no hand-run loop or tracking issue" "got: $openrc_out" ;;
    *) pass "setup_service (openrc): no hand-run loop or tracking issue" ;;
esac

# Re-running the installer on an OpenRC host whose service is already installed
# prints restart advice and records system mode for the closing hints.
# shellcheck disable=SC2016
openrc_up_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
    . "$INSTALL"
    has_openrc_service() { return 0; }
    warn_no_systemd /opt/fn/freenet openrc
' 2>&1)
case "$openrc_up_out" in
    *"NOT running"*|*"service install"*) fail "warn_no_systemd (openrc, installed): no install advice" "got: $openrc_up_out" ;;
    *"sudo /opt/fn/freenet service restart"*) pass "warn_no_systemd (openrc, installed): says how to restart" ;;
    *) fail "warn_no_systemd (openrc, installed): says how to restart" "got: $openrc_up_out" ;;
esac
# shellcheck disable=SC2016
openrc_mode=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
    . "$INSTALL"
    has_openrc_service() { return 0; }
    installed_service_mode=""
    warn_no_systemd /opt/fn/freenet openrc >/dev/null 2>&1
    echo "$installed_service_mode"
')
check_eq "warn_no_systemd (openrc, installed): records a system service for the closing hints" "system" "$openrc_mode"
# shellcheck disable=SC2016
openrc_sp_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
    . "$INSTALL"
    is_root() { return 1; }
    has_openrc_service() { return 0; }
    warn_no_systemd "/opt/My Apps/freenet" openrc
    has_openrc_service() { return 1; }
    warn_no_systemd "/opt/My Apps/freenet" openrc
' 2>&1)
case "$openrc_sp_out" in
    *"  sudo '/opt/My Apps/freenet' service restart"*"  sudo '/opt/My Apps/freenet' service install --system"*) pass "warn_no_systemd (openrc): quotes a path with spaces in the sudo hints" ;;
    *) fail "warn_no_systemd (openrc): quotes a path with spaces in the sudo hints" "got: $openrc_sp_out" ;;
esac
# Alpine ships doas, not sudo.
# shellcheck disable=SC2016
openrc_doas_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '
    . "$INSTALL"
    is_root() { return 1; }
    has_cmd() { [ "$1" = doas ]; }
    has_openrc_service() { return 1; }
    warn_no_systemd /opt/fn/freenet openrc
' 2>&1)
case "$openrc_doas_out" in
    *"  doas /opt/fn/freenet service install --system"*) pass "warn_no_systemd (openrc): names doas where there is no sudo" ;;
    *) fail "warn_no_systemd (openrc): names doas where there is no sudo" "got: $openrc_doas_out" ;;
esac
OPENRC_SUP_ROOT=$(make_init_root openrc-sup f:etc/freenet/openrc-supervisor)
OPENRC_MARKER_ROOT=$(make_init_root openrc-marker d:etc/init.d)
printf '#!/sbin/openrc-run\n# Managed by freenet service install\n' > "$OPENRC_MARKER_ROOT/etc/init.d/freenet"
OPENRC_FOREIGN_ROOT=$(make_init_root openrc-foreign d:etc/init.d)
printf '#!/sbin/openrc-run\n# Custom hand-written init script\n' > "$OPENRC_FOREIGN_ROOT/etc/init.d/freenet"
OPENRC_NOSVC_ROOT=$(make_init_root openrc-nosvc d:etc/init.d)
for case_root in "$OPENRC_SUP_ROOT:yes" "$OPENRC_MARKER_ROOT:yes" "$OPENRC_FOREIGN_ROOT:no" "$OPENRC_NOSVC_ROOT:no"; do
    # shellcheck disable=SC2016
    got=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; if has_openrc_service "$1"; then echo yes; else echo no; fi' _ "${case_root%:*}")
    check_eq "has_openrc_service: ${case_root%:*}" "${case_root##*:}" "$got"
done

# The printed loop is real shell that users paste, so run it. A fake binary
# exits 42 (update needed), then 1 (crash), then 43 (another node holds the
# port): the loop must update after each of the first two with the stop status
# forwarded, mark the node supervised, and stop on 43.
LOOP_BIN="$TEST_TMP/loop bin/freenet"
mkdir -p "$TEST_TMP/loop bin"
cat > "$LOOP_BIN" <<'EOF'
#!/bin/sh
d=$(dirname "$0")
if [ "$1" = network ]; then
    n=$(( $(cat "$d/n" 2>/dev/null || echo 0) + 1 ))
    echo "$n" > "$d/n"
    echo "network sup=${FREENET_SUPERVISED:-}" >> "$d/log"
    # From the 4th call exit 0 as well, so a loop that stops honouring 43
    # fails this test (an extra network line) instead of hanging it.
    case "$n" in 1) exit "${LOOP_FIRST_EXIT:-42}" ;; 2) exit 1 ;; 3) exit 43 ;; *) exit 0 ;; esac
fi
# "unset" when the variable is absent: the update after a 47 must set it empty.
echo "update post=${FREENET_POST_STOP_EXIT_CODE-unset} $*" >> "$d/log"
exit "${LOOP_UPDATE_RC:-0}"
EOF
chmod +x "$LOOP_BIN"
# shellcheck disable=SC2016
loop_src=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; warn_no_systemd "$1" s6' _ "$LOOP_BIN" \
    | sed -n '/^  while :; do$/,/^  done$/p')
# shellcheck disable=SC2016
sh -c 'sleep() { :; }; eval "$1"' _ "$loop_src"
expected=$(printf 'network sup=1\nupdate post=42 update --quiet\nnetwork sup=1\nupdate post=1 update --quiet\nnetwork sup=1')
check_eq "warn_no_systemd: printed loop updates with the stop status and stops on 43" "$expected" "$(cat "$TEST_TMP/loop bin/log")"
# A clean exit 0 stops the loop without updating, as the unit's ExecStopPost
# skips the updater for 0. A signal the node does not catch (SIGKILL, 137) is a
# stop like any other: update with that status and restart. (TERM and INT are
# caught by the node, which then exits 0.)
# Exit 47 (a non-Freenet process holds the client API port) checks for a
# release before the loop gives up, without the stop status, which would make
# the updater skip the check. If a release was installed the loop restarts
# the node on it; otherwise (2: nothing newer, or an update error) it stops.
# Before this the loop stopped on 47 at once, so a release whose own bug
# caused the 47 left the node on that release for good.
for case_ in 0:0 47:0 47:2 47:1 137:0; do
    first=${case_%:*}
    rm -f "$TEST_TMP/loop bin/log" "$TEST_TMP/loop bin/n"
    # shellcheck disable=SC2016
    LOOP_FIRST_EXIT=$first LOOP_UPDATE_RC=${case_#*:} sh -c 'sleep() { :; }; eval "$1"' _ "$loop_src"
    case "$case_" in
        0:0) expected='network sup=1' ;;
        47:0) expected=$(printf 'network sup=1\nupdate post= update --quiet\nnetwork sup=1\nupdate post=1 update --quiet\nnetwork sup=1') ;;
        47:*) expected=$(printf 'network sup=1\nupdate post= update --quiet') ;;
        *) expected=$(printf 'network sup=1\nupdate post=137 update --quiet\nnetwork sup=1\nupdate post=1 update --quiet\nnetwork sup=1') ;;
    esac
    check_eq "warn_no_systemd: printed loop on first exit $first, update exit ${case_#*:}" "$expected" "$(cat "$TEST_TMP/loop bin/log")"
done

# The loop is POSIX sh, which fish and csh users cannot paste as is, and
# nothing restarts it after a reboot: the advice must say both.
# shellcheck disable=SC2016
nosd_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; warn_no_systemd /opt/fn/freenet sysvinit' 2>&1)
case "$nosd_out" in
    *"(sh/bash syntax)"*) pass "warn_no_systemd: names the loop's shell syntax" ;;
    *) fail "warn_no_systemd: names the loop's shell syntax" "got: $nosd_out" ;;
esac
case "$nosd_out" in
    *"again after a reboot"*) pass "warn_no_systemd: says to restart the loop after a reboot" ;;
    *) fail "warn_no_systemd: says to restart the loop after a reboot" "got: $nosd_out" ;;
esac

# After warn_no_systemd the closing hints must not offer a bare
# `freenet network`, which would contradict the loop just printed.
# shellcheck disable=SC2016
hint_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; check_path() { return 0; }; print_closing_hints /opt/fn 0 1' 2>&1)
case "$hint_out" in
    *"freenet network"*|*"run Freenet manually"*) fail "print_closing_hints: no bare manual run after the no-systemd loop" "got: $hint_out" ;;
    *"127.0.0.1:7509"*) pass "print_closing_hints: no bare manual run after the no-systemd loop" ;;
    *) fail "print_closing_hints: no bare manual run after the no-systemd loop" "got: $hint_out" ;;
esac

# systemd booted but systemctl missing from PATH: supported, so say PATH, not
# "does not use systemd", and do not point at the non-systemd issue.
# shellcheck disable=SC2016
sd_nopath_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; warn_no_systemd /x/freenet systemd' 2>&1)
case "$sd_nopath_out" in
    *"does not use systemd"*|*"supports only systemd"*|*"issues/5125"*) fail "warn_no_systemd (systemd, no systemctl): blames PATH, not the init system" "got: $sd_nopath_out" ;;
    *"'systemctl' was not found on PATH"*) pass "warn_no_systemd (systemd, no systemctl): blames PATH, not the init system" ;;
    *) fail "warn_no_systemd (systemd, no systemctl): blames PATH, not the init system" "got: $sd_nopath_out" ;;
esac
# shellcheck disable=SC2016
unknown_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -c '. "$INSTALL"; warn_no_systemd /x/freenet unknown' 2>&1)
case "$unknown_out" in
    *"looks like: unknown"*) fail "warn_no_systemd (unknown): does not name 'unknown' as an init system" "got: $unknown_out" ;;
    *"could not tell"*) pass "warn_no_systemd (unknown): does not name 'unknown' as an init system" ;;
    *) fail "warn_no_systemd (unknown): does not name 'unknown' as an init system" "got: $unknown_out" ;;
esac

# main() must decide this BEFORE asking "Set up ... background service? [Y/n]":
# offering a service the installer cannot create, then failing, is the bug.
# It must also come before the FREENET_NO_SERVICE branch, whose advice
# (`service install`) cannot work without systemd.
# Source check (main() downloads), bounded to main's body.
nosd_main_body=$(awk '/^main\(\) \{/ { f = 1 } f { print } f && /^\}/ { exit }' "$INSTALL")
nosd_before_prompt=${nosd_main_body%%Set up Freenet to run as an auto-updating*}
if [ "$nosd_before_prompt" = "$nosd_main_body" ]; then
    fail "main: checks for systemd before the service prompt" "service prompt not found in main"
else
    # shellcheck disable=SC2016
    case "$nosd_before_prompt" in
        *'if [ "$os" = "linux" ] && ! systemd_running ""; then'*'warn_no_systemd "$install_dir/freenet"'*'elif [ "${FREENET_NO_SERVICE:-0}" = "1" ]'*) pass "main: checks for systemd before the service prompt" ;;
        *) fail "main: checks for systemd before the service prompt" "no systemd_running/warn_no_systemd guard ahead of the prompt" ;;
    esac
fi

# ── main(): a user service the installer stopped is started again ──
# main() stops an active systemd user service before replacing the binary. Every
# way out of the script after that must start it again, not just setup_service.
# Drives the real main() with the network, tar and systemctl stubbed.
#   $1: stubs evaluated before main (shell code)
#   $2: "active" or "inactive", the user service's state before the run
#   $3: FREENET_NO_SERVICE value, $4: stdin (the answer to the service prompt)
# Leaves the output in $svc_out, the exit status in $svc_rc, and the
# state-changing systemctl calls, comma-separated, in $svc_calls.
run_main_service() {
    svc_dir="$MAINSVC_TMP/run"
    rm -rf "$svc_dir"
    mkdir -p "$svc_dir/home" "$svc_dir/inst"
    printf '#!/bin/sh\necho "Freenet 0.2.176"\n' > "$svc_dir/inst/freenet"
    chmod +x "$svc_dir/inst/freenet"
    printf '%s\n' "$2" > "$svc_dir/state"
    : > "$svc_dir/calls"
    # shellcheck disable=SC2016  # the script is for the inner shell
    svc_out=$(printf '%s\n' "$4" | FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" \
        HOME="$svc_dir/home" FREENET_INSTALL_DIR="$svc_dir/inst" \
        FREENET_VERSION=0.2.177 FREENET_NO_SERVICE="$3" SVC_DIR="$svc_dir" $MAINSVC_SHELL -c '
        . "$INSTALL"
        detect_os() { echo linux; }
        is_root() { return 1; }
        download() { echo x > "$2"; }
        try_download() { echo x > "$2"; }
        verify_manifest_signature() { :; }
        verify_checksum() { :; }
        get_expected_checksum() { echo abc; }
        restore_install_context() { :; }
        configure_telemetry() { :; }
        systemd_running() { return 0; }
        pgrep() { return 0; }
        tar() {
            for b in freenet fdev; do
                printf "#!/bin/sh\necho \"Freenet 0.2.177\"\n" > "$tmp_dir/$b"
            done
        }
        systemctl() {
            case "$*" in
                "--user is-active"*) [ "$(cat "$SVC_DIR/state")" = active ] ;;
                "--user stop freenet")
                    echo stop >> "$SVC_DIR/calls"; echo inactive > "$SVC_DIR/state" ;;
                "--user start freenet")
                    echo start >> "$SVC_DIR/calls"; echo active > "$SVC_DIR/state" ;;
                is-active*) return 3 ;;
                "show -p FragmentPath freenet") echo "FragmentPath=" ;;
                *) echo "unexpected: $*" >> "$SVC_DIR/calls"; return 1 ;;
            esac
        }
        eval "$1"
        main
    ' _ "$1" 2>&1)
    svc_rc=$?
    svc_calls=$(paste -sd, "$svc_dir/calls")
}
MAINSVC_TMP=$(mktemp -d)
MAINSVC_SHELL="sh" # may hold an argument, so it is expanded unquoted
# A start that fails, as when the user manager cannot start the unit.
# shellcheck disable=SC2016
START_FAILS='systemctl() {
    case "$*" in
        "--user is-active"*) [ "$(cat "$SVC_DIR/state")" = active ] ;;
        "--user stop freenet") echo stop >> "$SVC_DIR/calls"; echo inactive > "$SVC_DIR/state" ;;
        "--user start freenet") echo start >> "$SVC_DIR/calls"; return 1 ;;
        *) return 3 ;;
    esac
}'

# An active system service that runs the binary being installed.
# shellcheck disable=SC2016
SYSTEM_ACTIVE='linux_service_is_active() { [ "$1" = system ]; }
    has_system_unit() { return 0; }
    existing_system_unit_binary() { echo "$install_dir/freenet"; }
    existing_system_unit_user() { echo alice; }'

for how in FREENET_NO_SERVICE=1 "answer n"; do
    if [ "$how" = "answer n" ]; then no_service=0; else no_service=1; fi

    run_main_service '' active "$no_service" n
    check_eq "main ($how): an active user service is stopped, then started again" "stop,start rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"NOT running under a service manager"*|*"To run Freenet manually"*)
            fail "main ($how): does not call the restarted service unsupervised" "got: $svc_out" ;;
        *"Service restarted!"*"Freenet service started."*)
            pass "main ($how): reports that the existing service was restarted" ;;
        *) fail "main ($how): reports that the existing service was restarted" "got: $svc_out" ;;
    esac

    # One failed start: say how to start it, claim nothing, and do not fail the
    # install or try again from the exit trap.
    run_main_service "$START_FAILS" active "$no_service" n
    check_eq "main ($how): a failed restart does not fail the install" "stop,start rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"Service restarted!"*|*"Freenet service started."*)
            fail "main ($how): a failed restart is not reported as success" "got: $svc_out" ;;
        *"systemctl --user start freenet"*) pass "main ($how): a failed restart prints the start command" ;;
        *) fail "main ($how): a failed restart prints the start command" "got: $svc_out" ;;
    esac

    # An active system service was never stopped: say how to move it to the new
    # binary, not that nothing supervises the node.
    run_main_service "$SYSTEM_ACTIVE" inactive "$no_service" n
    check_eq "main ($how): an active system service is left alone" " rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"NOT running under a service manager"*|*"service install --system"*|*"To run Freenet manually"*|*"Freenet service started."*)
            fail "main ($how): says how to restart the active system service" "got: $svc_out" ;;
        *"  sudo systemctl restart freenet"*"installed as a system service"*)
            pass "main ($how): says how to restart the active system service" ;;
        *) fail "main ($how): says how to restart the active system service" "got: $svc_out" ;;
    esac

    # That service runs another binary, so restarting it would change nothing.
    run_main_service "$SYSTEM_ACTIVE
        existing_system_unit_binary() { echo '/srv/alice/bin/freenet'; }" inactive "$no_service" n
    check_eq "main ($how): a system service with another binary is left alone" " rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"NOT running under a service manager"*|*"systemctl restart"*|*"To run Freenet manually"*)
            fail "main ($how): says the system service runs another binary" "got: $svc_out" ;;
        *"/srv/alice/bin/freenet"*"'alice'"*"| FREENET_INSTALL_DIR=/srv/alice/bin sh"*"installed as a system service"*)
            pass "main ($how): says the system service runs another binary" ;;
        *) fail "main ($how): says the system service runs another binary" "got: $svc_out" ;;
    esac

    # Its unit is not where `service install` writes it: claim nothing about it.
    # `sudo freenet uninstall` would not find that unit either.
    run_main_service "$SYSTEM_ACTIVE
        has_system_unit() { return 1; }
        existing_system_unit_binary() { :; }" inactive "$no_service" n
    check_eq "main ($how): a system service from elsewhere is left alone" " rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"NOT running under a service manager"*|*"To run Freenet manually"*|*"installed as a system service"*)
            fail "main ($how): admits it cannot tell which binary the system service runs" "got: $svc_out" ;;
        *"could not tell which binary"*"sudo systemctl restart freenet"*)
            pass "main ($how): admits it cannot tell which binary the system service runs" ;;
        *) fail "main ($how): admits it cannot tell which binary the system service runs" "got: $svc_out" ;;
    esac

    # Both active: the user service this run stopped must still come back, here
    # and not from the exit trap, and the system service still needs a restart.
    run_main_service "$SYSTEM_ACTIVE" active "$no_service" n
    check_eq "main ($how): an active system service does not stop the user service restart" "stop,start rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"asked systemd to start it again"*|*"NOT running under a service manager"*)
            fail "main ($how): reports on both services" "got: $svc_out" ;;
        *"Service restarted!"*"sudo systemctl restart freenet"*"Freenet service started."*)
            pass "main ($how): reports on both services" ;;
        *) fail "main ($how): reports on both services" "got: $svc_out" ;;
    esac

    # Nothing was running as a user service: start nothing, keep the warning.
    run_main_service '' inactive "$no_service" n
    check_eq "main ($how): a service that was not active is not started" " rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"NOT running under a service manager"*) pass "main ($how): still warns when there is no active service" ;;
        *) fail "main ($how): still warns when there is no active service" "got: $svc_out" ;;
    esac
done

# What the active system unit runs, as existing_system_unit_binary reports it,
# and the advice that must follow. The unit has no User=, so it runs as root.
# shellcheck disable=SC2016
for unit_case in \
    'the same file, spelled differently|$install_dir/../inst/freenet|To switch it to the version just installed' \
    "a path that needs quoting|/srv/a\&b/freenet|run this as 'root'*FREENET_INSTALL_DIR='/srv/a&b' sh" \
    'a wrapper script|/bin/sh|could not tell which binary' \
    'a systemd prefix|-/srv/freenet|could not tell which binary'; do
    unit_name=${unit_case%%|*}; unit_want=${unit_case##*|}
    unit_bin=${unit_case#*|}; unit_bin=${unit_bin%|*}
    run_main_service "$SYSTEM_ACTIVE
        existing_system_unit_user() { :; }
        existing_system_unit_binary() { echo $unit_bin; }" inactive 1 n
    # shellcheck disable=SC2254  # unit_want is a pattern
    case "$svc_rc $svc_out" in
        "0 "*$unit_want*) pass "main: active system service, unit runs $unit_name" ;;
        *) fail "main: active system service, unit runs $unit_name" "got: rc=$svc_rc $svc_out" ;;
    esac
done

# Failures after the stop: the exit trap starts the service and the installer
# still reports its own exit status.
run_main_service 'mv() { return 1; }' active 0 y
check_eq "main: a failed mv starts the stopped service again" "stop,start rc=1" "$svc_calls rc=$svc_rc"
# shellcheck disable=SC2016
run_main_service 'verify_extracted_version() { :; }
    tar() { for b in freenet fdev; do printf "#!/bin/sh\nexit 1\n" > "$tmp_dir/$b"; done; }' active 0 y
check_eq "main: a failing --version check starts the stopped service again" "stop,start rc=1" "$svc_calls rc=$svc_rc"
case "$svc_out" in
    *"Service restarted!"*) fail "main: after a failure, does not claim the node is running" "got: $svc_out" ;;
    *"systemctl --user status freenet"*) pass "main: after a failure, says how to check the service" ;;
    *) fail "main: after a failure, says how to check the service" "got: $svc_out" ;;
esac
run_main_service "mv() { return 1; }
$START_FAILS" active 0 y
check_eq "main: a failed start from the exit trap keeps the exit status" "stop,start rc=1" "$svc_calls rc=$svc_rc"
case "$svc_out" in
    *"asked systemd to start it again"*) fail "main: a failed start from the exit trap is reported" "got: $svc_out" ;;
    *"could not start it again"*) pass "main: a failed start from the exit trap is reported" ;;
    *) fail "main: a failed start from the exit trap is reported" "got: $svc_out" ;;
esac
# A stop that fails may still have stopped the node.
# shellcheck disable=SC2016
STOP_FAILS='systemctl() {
    case "$*" in
        "--user is-active"*) return 0 ;;
        "--user stop freenet") echo stop >> "$SVC_DIR/calls"; return 5 ;;
        "--user start freenet") echo start >> "$SVC_DIR/calls" ;;
        *) return 3 ;;
    esac
}'
run_main_service "$STOP_FAILS" active 0 y
check_eq "main: a failed stop is undone" "stop,start rc=5" "$svc_calls rc=$svc_rc"
run_main_service 'mv() { return 1; }; rm() { return 1; }' active 0 y
check_eq "main: a failed temp dir removal does not skip the start" "stop,start rc=1" "$svc_calls rc=$svc_rc"
run_main_service 'verify_extracted_version() { error "wrong version"; }' active 0 y
check_eq "main: a failure before the stop leaves the service alone" " rc=1" "$svc_calls rc=$svc_rc"
# shellcheck disable=SC2016
run_main_service 'mktemp() { mkdir "$SVC_DIR/tmp"; echo "$SVC_DIR/tmp"; : > "$SVC_DIR/tmp-made"; }' active 1 n
if [ -e "$MAINSVC_TMP/run/tmp-made" ] && [ ! -e "$MAINSVC_TMP/run/tmp" ]; then
    pass "main: the temp dir is still removed on exit"
else
    fail "main: the temp dir is still removed on exit" "not made, or left behind"
fi

# Signals, in each shell that may be running `curl ... | sh`: they differ in
# whether a signal runs the EXIT trap and in what a second one does to it.
for shell in dash bash "bash --posix" "busybox sh"; do
    command -v "${shell%% *}" >/dev/null 2>&1 || continue
    MAINSVC_SHELL=$shell
    for sig in HUP:129 INT:130 PIPE:141 TERM:143; do
        # A signal ignored when a shell starts (nohup, a background job) cannot
        # be trapped, so there is nothing to test.
        if sh -c "trap 'exit 0' ${sig%:*}; kill -${sig%:*} \$\$; exit 1"; then :; else
            echo "SKIP  main ($shell): SIG${sig%:*} is ignored in this environment"
            continue
        fi
        run_main_service "configure_telemetry() { kill -${sig%:*} \$\$; }" active 0 y
        check_eq "main ($shell): SIG${sig%:*} starts the stopped service again" "stop,start rc=${sig#*:}" "$svc_calls rc=$svc_rc"
    done
    # Closing a terminal sends HUP twice. The second one lands in the cleanup.
    # shellcheck disable=SC2016
    run_main_service 'configure_telemetry() { kill -TERM $$; }; rm() { kill -TERM $$; }' active 0 y
    check_eq "main ($shell): a second signal does not cancel the start" "stop,start rc=143" "$svc_calls rc=$svc_rc"
    # shellcheck disable=SC2016
    run_main_service 'mv() { return 1; }; rm() { kill -TERM $$; }' active 0 y
    check_eq "main ($shell): a signal during cleanup after an error does not cancel the start" "stop,start rc=1" "$svc_calls rc=$svc_rc"
    # A signal that interrupts the start itself: the cleanup starts it.
    # shellcheck disable=SC2016
    run_main_service 'systemctl() {
        case "$*" in
            "--user is-active"*) return 0 ;;
            "--user stop freenet") echo stop >> "$SVC_DIR/calls" ;;
            "--user start freenet")
                echo start >> "$SVC_DIR/calls"
                if [ ! -e "$SVC_DIR/hit" ]; then : > "$SVC_DIR/hit"; kill -TERM $$; return 143; fi ;;
            *) return 3 ;;
        esac
    }' active 1 n
    check_eq "main ($shell): an interrupted start is done by the cleanup" "stop,start,start rc=143" "$svc_calls rc=$svc_rc"
done
MAINSVC_SHELL="sh"

# With the real setup_service, which restarts the service through the installed
# binary: main() steps in only when nothing was started in its place.
#   $FAKE_BIN_FAIL: subcommand of `freenet service` that fails
# shellcheck disable=SC2016
REAL_SETUP='is_root() { return 1; }
    selinux_active() { return 1; }
    has_user_unit() { return 0; }
    has_system_unit() { return 1; }
    verify_extracted_version() { :; }
    tar() {
        for b in freenet fdev; do
            printf "%s\n" "#!/bin/sh" "[ \"\$1\" = --version ] && exit 0" \
                "echo \"bin-\$2\" >> \"\$SVC_DIR/calls\"" "[ \"\$2\" != \"$FAKE_BIN_FAIL\" ]" > "$tmp_dir/$b"
        done
    }'
run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP" active 0 y
check_eq "main: no second start after setup_service restarted the service" "stop,bin-install,bin-restart rc=0" "$svc_calls rc=$svc_rc"
run_main_service "FAKE_BIN_FAIL=restart; $REAL_SETUP" active 0 y
check_eq "main: no second start after setup_service failed to restart it" "stop,bin-install,bin-restart rc=0" "$svc_calls rc=$svc_rc"
run_main_service "FAKE_BIN_FAIL=install; $REAL_SETUP" active 0 y
check_eq "main: a failed service install starts the stopped service again" "stop,bin-install,start rc=0" "$svc_calls rc=$svc_rc"
case "$svc_out" in
    *"NOT running under a service manager"*|*"To run Freenet manually"*)
        fail "main: a failed service install does not call the restarted service unsupervised" "got: $svc_out" ;;
    *"User service installation failed."*"Service restarted!"*"Freenet service started."*)
        pass "main: a failed service install does not call the restarted service unsupervised" ;;
    *) fail "main: a failed service install does not call the restarted service unsupervised" "got: $svc_out" ;;
esac
# A system unit wins over the user unit, but nothing starts it: either sudo is
# refused, or it was stopped before and stays so. Uninstalling still needs sudo.
for sudo_stub in 'return 1' 'shift; "$@"'; do
    run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP
        has_system_unit() { return 0; }; existing_system_unit_user() { :; }
        has_cmd() { [ \"\$1\" = systemctl ]; }
        sudo() { $sudo_stub; }" active 0 y
    case "$svc_calls rc=$svc_rc" in
        "stop,start rc=0"|"stop,bin-install,start rc=0") pass "main: an idle system service does not leave the node down (sudo: $sudo_stub)" ;;
        *) fail "main: an idle system service does not leave the node down (sudo: $sudo_stub)" "got: $svc_calls rc=$svc_rc" ;;
    esac
    case "$svc_out" in
        *"Service restarted!"*"Freenet service started."*"installed as a system service"*)
            pass "main: says so, and how to uninstall the system unit (sudo: $sudo_stub)" ;;
        *) fail "main: says so, and how to uninstall the system unit (sudo: $sudo_stub)" "got: $svc_out" ;;
    esac
done
# setup_service gives up or leaves the unit alone while a system service runs:
# a root login without SUDO_USER, a unit that belongs to another user, a sudo
# that fails, and `curl | sudo sh` with a binary the service user cannot run.
for give_up in 'existing_system_unit_user() { :; }; is_root() { return 0; }; unset SUDO_USER' \
    'SUDO_USER=bob' \
    'SUDO_USER=alice; sudo() { return 1; }' \
    'SUDO_USER=alice; getent() { return 1; }; is_root() { return 0; }; sudo() { return 1; }'; do
    run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP
        $SYSTEM_ACTIVE
        has_system_unit() { return 0; }
        $give_up" inactive 0 y
    check_eq "main: setup leaves the active system service alone ($give_up)" " rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"NOT running under a service manager"*|*"To run Freenet manually"*)
            fail "main: setup does not call the active system service unsupervised ($give_up)" "got: $svc_out" ;;
        *"restart"*"installed as a system service"*)
            pass "main: setup does not call the active system service unsupervised ($give_up)" ;;
        *) fail "main: setup does not call the active system service unsupervised ($give_up)" "got: $svc_out" ;;
    esac
done
# What setup_service says about a system service it could not refresh (sudo fails)
# or must not (the unit belongs to another user). Fields: name, whether the
# service is active, the binary its unit runs, a pattern the output must match,
# and one it must not.
# shellcheck disable=SC2016
for why in "refresh failed" "other user"; do
    case "$why" in
        "refresh failed") why_stubs='SUDO_USER=alice; sudo() { return 1; }' ;;
        *) why_stubs='SUDO_USER=bob' ;;
    esac
    for unit_case in \
        'active, same file|0|$install_dir/freenet|still runs*sudo systemctl restart freenet|NOT update' \
        'active, same file spelled differently|0|$install_dir/..//inst/freenet|still runs*sudo systemctl restart freenet|NOT update' \
        "active, another binary|0|/opt/freenet/freenet|'/opt/freenet/freenet', which this run did NOT update*'alice'*FREENET_INSTALL_DIR=/opt/freenet sh|systemctl restart" \
        'stopped, same file|1|$install_dir/freenet|was not running*sudo systemctl start freenet|systemctl restart' \
        "stopped, another binary|1|/opt/freenet/freenet|was not running*'/opt/freenet/freenet', which this run did NOT update|systemctl start" \
        'stopped, a wrapper script|1|/bin/sh|was not running*could not tell which binary*sudo systemctl start freenet|systemctl restart'; do
        IFS='|' read -r unit_name unit_rc unit_bin unit_want unit_not <<EOF
$unit_case
EOF
        run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP
            $SYSTEM_ACTIVE
            linux_service_is_active() { [ \$1 = system ] && return $unit_rc; return 1; }
            existing_system_unit_binary() { echo $unit_bin; }
            $why_stubs" inactive 0 y
        check_eq "main ($why): the system service is left alone ($unit_name)" " rc=0" "$svc_calls rc=$svc_rc"
        # The advice on the unit as it is, without how to refresh it.
        svc_asis=${svc_out#*Or leave its unit as it is:}
        # shellcheck disable=SC2254  # unit_want and unit_not are patterns
        case "$svc_asis" in
            *"binary is in place"*|*$unit_not*)
                fail "main ($why): says what the system service runs ($unit_name)" "got: $svc_out" ;;
            *$unit_want*) pass "main ($why): says what the system service runs ($unit_name)" ;;
            *) fail "main ($why): says what the system service runs ($unit_name)" "got: $svc_out" ;;
        esac
        case "$why, $unit_name:$svc_out" in
            "refresh failed, stopped"*"systemctl restart"*)
                fail "main ($why): explains the unit itself ($unit_name)" "starts a stopped service: $svc_out" ;;
            "refresh failed, active"*"freenet service install --system"*"systemctl restart freenet"*"Or leave its unit"*|\
            "refresh failed, stopped"*"freenet service install --system"*"Or leave its unit"*|\
            "other user, "*"runs as user 'alice'"*)
                pass "main ($why): explains the unit itself ($unit_name)" ;;
            *) fail "main ($why): explains the unit itself ($unit_name)" "got: $svc_out" ;;
        esac
    done
done
# A system service whose unit is outside /etc/systemd/system (a distribution
# package's, say): neither override it nor add a user service, whether or not
# sudo works, as root too.
# shellcheck disable=SC2016
PACKAGED='has_user_unit() { return 1; }
    systemctl() {
        case "$*" in
            "show -p FragmentPath freenet") echo "FragmentPath=$OTHER_UNIT" ;;
            "is-active --quiet freenet") return "$SYS_RC" ;;
            "--user is-active"*) return 3 ;;
            *) echo "unexpected: $*" >> "$SVC_DIR/calls"; return 1 ;;
        esac
    }'
# shellcheck disable=SC2016
for who in 'sudo() { [ "$1" != -n ] || return 0; shift; "$@"; }' 'sudo() { return 1; }' \
    'SUDO_USER=alice; getent() { return 1; }; is_root() { return 0; }; sudo() { return 0; }'; do
    for sys_rc in 0 3; do
        run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; OTHER_UNIT='$OTHER_UNIT'; SYS_RC=$sys_rc; $PACKAGED; $who" inactive 0 y
        check_eq "main: a packaged system service is left alone (is-active: $sys_rc, $who)" " rc=0" "$svc_calls rc=$svc_rc"
        if [ "$sys_rc" = 0 ]; then verb=restart; else verb=start; fi
        case "$svc_out" in
            # No `service install` command: nothing has checked that the service
            # user can run and update this binary (under /root after `sudo sh`).
            *"NOT running under a service manager"*|*"installed as a system service"*|*"Freenet service started."*|*"/freenet service install"*|*"/freenet' service install"*)
                fail "main: says so, and how to replace it (is-active: $sys_rc, $who)" "got: $svc_out" ;;
            *"did not set up:"*"$OTHER_UNIT"*"sudo systemctl $verb freenet"*"To run the version from this installer as the service instead"*"remove that one"*"re-run the installer without sudo"*)
                pass "main: says so, and how to replace it (is-active: $sys_rc, $who)" ;;
            *) fail "main: says so, and how to replace it (is-active: $sys_rc, $who)" "got: $svc_out" ;;
        esac
    done
done
# The same unit, stopped, when no service is set up: no command that would
# override it or add a user service beside it.
for how in FREENET_NO_SERVICE=1 "answer n"; do
    if [ "$how" = "answer n" ]; then no_service=0; else no_service=1; fi
    run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; OTHER_UNIT='$OTHER_UNIT'; SYS_RC=3; $PACKAGED" inactive "$no_service" n
    check_eq "main ($how): a stopped packaged system service is left alone" " rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"/freenet service install"*|*"/freenet' service install"*)
            fail "main ($how): advises no command that overrides a packaged service" "got: $svc_out" ;;
        *"NOT running under a service manager"*"did not set up:"*"$OTHER_UNIT"*"this run set up no other service"*"sudo systemctl start freenet"*"To run the version from this installer as the service instead"*)
            pass "main ($how): advises no command that overrides a packaged service" ;;
        *) fail "main ($how): advises no command that overrides a packaged service" "got: $svc_out" ;;
    esac
done
# systemd also reports the file of a unit that this installer wrote, in
# /etc/systemd/system. That one is not from elsewhere: do not say so.
run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; OTHER_UNIT='$OTHER_UNIT'; SYS_RC=3; $PACKAGED
    has_system_unit() { return 0; }; existing_system_unit_user() { :; }; existing_system_unit_binary() { :; }" inactive 0 n
case "$svc_out" in
    *"did not set up:"*) fail "main (answer n): a stopped service of ours is not called someone else's" "got: $svc_out" ;;
    *"existing Freenet system service was not running"*) pass "main (answer n): a stopped service of ours is not called someone else's" ;;
    *) fail "main (answer n): a stopped service of ours is not called someone else's" "got: $svc_out" ;;
esac
# A stopped service that this installer did set up. For a system service, name no
# `service install` command: it could re-point the unit to another user (bob, for
# alice's), or to a binary under /root that alice cannot run (after `sudo sh`).
# For a user service, name only the command that refreshes it.
# Fields: name, stubs, the `service install` commands wanted, a pattern the
# output must match.
# shellcheck disable=SC2016
ALICE_UNIT='has_system_unit() { return 0; }; existing_system_unit_user() { echo alice; }
    existing_system_unit_binary() { echo /srv/alice/bin/freenet; }'
for how in FREENET_NO_SERVICE=1 "answer n" "user service install fails"; do
    no_service=0 answer=n want_calls=""
    case "$how" in
        FREENET_NO_SERVICE=1) no_service=1 ;;
        "user service"*) answer=y want_calls=bin-install ;;
    esac
    for unit_case in \
        "another user's system service|$ALICE_UNIT; SUDO_USER=bob||was not running*run this as 'alice'*FREENET_INSTALL_DIR=/srv/alice/bin sh" \
        "another user's system service, own user service|$ALICE_UNIT; SUDO_USER=bob; has_user_unit() { return 0; }||was not running*run this as 'alice'" \
        "own system service, sudo sh|$ALICE_UNIT; SUDO_USER=alice; getent() { return 1; }; is_root() { return 0; }; sudo() { return 1; }||was not running*run this as 'alice'*FREENET_INSTALL_DIR=/srv/alice/bin sh" \
        "own system service, root login|$ALICE_UNIT; unset SUDO_USER; is_root() { return 0; }||was not running*run this as 'alice'" \
        "own system service, same binary|$ALICE_UNIT; SUDO_USER=alice; existing_system_unit_binary() { echo \$install_dir/freenet; }||was not running*sudo systemctl start freenet" \
        "own user service|OTHER_UNIT=; has_user_unit() { return 0; }|user|already has a user service" \
        "own user service, packaged system service|has_user_unit() { return 0; }|user|already has a user service"; do
        unit_name=${unit_case%%|*} unit_rest=${unit_case#*|}
        unit_stubs=${unit_rest%%|*} unit_rest=${unit_rest#*|}
        unit_cmds=${unit_rest%%|*} unit_want=${unit_rest#*|}
        # With a system service, setup does not get as far as a user service.
        case "$how, $unit_cmds" in
            "user service install fails, user") ;;
            "user service install fails, "*) continue ;;
        esac
        run_main_service "FAKE_BIN_FAIL=install; $REAL_SETUP; OTHER_UNIT='$OTHER_UNIT'; SYS_RC=3; $PACKAGED
            $unit_stubs" inactive "$no_service" "$answer"
        check_eq "main ($how): a stopped service is left alone ($unit_name)" "$want_calls rc=0" "$svc_calls rc=$svc_rc"
        got_cmds=$(printf '%s\n' "$svc_out" | sed -n \
            -e 's/^.*freenet service install --system$/system/p' -e 's/^.*freenet service install$/user/p' | paste -sd, -)
        check_eq "main ($how): names only the command that fits ($unit_name)" "$unit_cmds" "$got_cmds"
        # shellcheck disable=SC2254  # unit_want is a pattern
        case "$svc_out" in
            *"did not set up:"*) fail "main ($how): says which service exists ($unit_name)" "got: $svc_out" ;;
            *"NOT running under a service manager"*$unit_want*) pass "main ($how): says which service exists ($unit_name)" ;;
            *) fail "main ($how): says which service exists ($unit_name)" "got: $svc_out" ;;
        esac
    done
done
# `curl | sudo sh`, where sudo usually sets HOME=/root. $ALICE_HOME is the home of
# the user who ran sudo, with a user service unless a case removes it. sudo always
# works, so nothing but that unit keeps setup from installing a system service.
# Fields: name, stubs, the calls that answer y makes, a pattern the output must
# match if no service is set up.
# shellcheck disable=SC2016
SUDO_SH='SUDO_USER=alice; is_root() { return 0; }; sudo() { return 0; }
    ALICE_HOME="$SVC_DIR/alice"; ALICE_UNIT_FILE="$ALICE_HOME/.config/systemd/user/freenet.service"
    mkdir -p "${ALICE_UNIT_FILE%/*}"; : > "$ALICE_UNIT_FILE"
    has_user_unit() { [ -f "$HOME/.config/systemd/user/freenet.service" ]; }
    getent() { [ "$*" = "passwd alice" ] && echo "alice:x:1000:1000:Alice:$ALICE_HOME:/bin/sh"; }'
rerun_as_alice="'alice' WITHOUT sudo:*curl -fsSL https://freenet.org/install.sh | sh"
for how in FREENET_NO_SERVICE=1 "answer n" "answer y"; do
    no_service=0 answer=${how#answer }
    [ "$how" != FREENET_NO_SERVICE=1 ] || no_service=1
    # shellcheck disable=SC2016
    for sudo_case in \
        "user service|OTHER_UNIT=||'alice' already has a Freenet user service*$rerun_as_alice" \
        "user service, packaged system service|:||'alice' already has a Freenet user service*$rerun_as_alice" \
        'user service, sudo keeps HOME|OTHER_UNIT=; HOME=$ALICE_HOME||'"'alice' already has a Freenet user service*$rerun_as_alice" \
        'no service|OTHER_UNIT=; rm "$ALICE_UNIT_FILE"|bin-install,bin-start|NOT running under a service manager*'"$rerun_as_alice" \
        'root login|OTHER_UNIT=; unset SUDO_USER||og in as *curl -fsSL https://freenet.org/install.sh | sh' \
        'root ran sudo|OTHER_UNIT=; SUDO_USER=root||non-root user*curl -fsSL https://freenet.org/install.sh | sh'; do
        sudo_name=${sudo_case%%|*} sudo_rest=${sudo_case#*|}
        sudo_stubs=${sudo_rest%%|*} sudo_rest=${sudo_rest#*|}
        sudo_calls=${sudo_rest%%|*} sudo_want=${sudo_rest#*|}
        [ "$answer" = y ] || sudo_calls=""
        run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; OTHER_UNIT='$OTHER_UNIT'; SYS_RC=3; $PACKAGED
            $SUDO_SH; $sudo_stubs" inactive "$no_service" "$answer"
        check_eq "main ($how, sudo sh): sets up no service beside an existing one ($sudo_name)" "$sudo_calls rc=0" "$svc_calls rc=$svc_rc"
        [ -z "$sudo_calls" ] || continue
        # shellcheck disable=SC2254  # sudo_want is a pattern
        case "$svc_out" in
            *"/freenet service install"*) fail "main ($how, sudo sh): says what to do instead ($sudo_name)" "names root's binary: $svc_out" ;;
            *"already has"*"To run Freenet manually"*) fail "main ($how, sudo sh): says what to do instead ($sudo_name)" "advises a second node: $svc_out" ;;
            *$sudo_want*) pass "main ($how, sudo sh): says what to do instead ($sudo_name)" ;;
            *) fail "main ($how, sudo sh): says what to do instead ($sudo_name)" "got: $svc_out" ;;
        esac
    done
done
# The usual `curl | sudo sh`: the binary is under /root, where alice cannot run it.
# Neither the service advice nor the closing hints may name it as hers to run, and
# without sudo uninstall.sh would remove her own install, not this one.
# Fields: name, stubs, a pattern the output must match before the removal command.
# shellcheck disable=SC2016
ROOT_BIN='rm "$ALICE_UNIT_FILE"; OTHER_UNIT=
    sudo() { case "$*" in *"test -x"*) return 1 ;; esac; }
    has_runit_service() { return 1; }; has_openrc_service() { return 1; }'
NO_SYSTEMD='systemd_running() { return 1; }; detect_init_system()'
for how in FREENET_NO_SERVICE=1 "answer n" "answer y"; do
    no_service=0 answer=${how#answer }
    [ "$how" != FREENET_NO_SERVICE=1 ] || no_service=1
    for root_case in \
        "systemd|:" \
        "runit|$NO_SYSTEMD { echo runit; }" \
        "runit, existing service|$NO_SYSTEMD { echo runit; }; has_runit_service() { return 0; }" \
        "openrc|$NO_SYSTEMD { echo openrc; }" \
        "openrc, existing service|$NO_SYSTEMD { echo openrc; }; has_openrc_service() { return 0; }" \
        "sysvinit|$NO_SYSTEMD { echo sysvinit; }"; do
        root_name=${root_case%%|*}
        run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; SYS_RC=3; $PACKAGED
            $SUDO_SH; $ROOT_BIN; ${root_case#*|}" inactive "$no_service" "$answer"
        check_eq "main ($how, sudo sh, root's binary): sets up no service ($root_name)" " rc=0" "$svc_calls rc=$svc_rc"
        root_bin="$svc_dir/inst/freenet"
        # shellcheck disable=SC2254  # rerun_as_alice is a pattern
        case "$svc_out" in
            *"$root_bin network"*|*"$root_bin service"*|*"$root_bin uninstall"*|*uninstall.sh*|*"not in your PATH"*|*"Do NOT prefix"*)
                fail "main ($how, sudo sh, root's binary): names only commands that work ($root_name)" "got: $svc_out" ;;
            *$rerun_as_alice*"  sudo rm $root_bin $svc_dir/inst/fdev"*)
                pass "main ($how, sudo sh, root's binary): names only commands that work ($root_name)" ;;
            *) fail "main ($how, sudo sh, root's binary): names only commands that work ($root_name)" "got: $svc_out" ;;
        esac
    done
done
# With a system service running, the uninstall command still needs sudo and the
# full path, but alice's PATH has no use for root's directory.
# shellcheck disable=SC2016
run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; $SYSTEM_ACTIVE; $SUDO_SH; $ROOT_BIN" inactive 1 n
case "$svc_out" in
    *"not in your PATH"*|*"sudo rm "*) fail "main (sudo sh, root's binary): closing hints beside a system service" "got: $svc_out" ;;
    *"  sudo $svc_dir/inst/freenet uninstall"*) pass "main (sudo sh, root's binary): closing hints beside a system service" ;;
    *) fail "main (sudo sh, root's binary): closing hints beside a system service" "got: $svc_out" ;;
esac
# alice can run the binary but not delete it (/usr/local/bin, say), or not even run
# it: uninstalling needs sudo. A stopped system service that runs this very binary
# must go with it; any other service must not.
for lacks in -x -w; do
    for unit_case in "no service|:|rm" \
        "service with this binary|existing_system_unit_binary() { echo \"\$INST/freenet\"; }|uninstall" \
        "service with another binary|existing_system_unit_binary() { echo /srv/alice/bin/freenet; }|rm"; do
        unit_name=${unit_case%%|*} unit_rest=${unit_case#*|}
        # shellcheck disable=SC2016
        lacks_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" LACKS="$lacks" INST="/opt/My Apps" sh -eu -c '
            . "$INSTALL"
            SUDO_USER=alice
            is_root() { return 0; }
            sudo() { case "$*" in *"test $LACKS"*) return 1 ;; esac; }
            existing_system_unit_binary() { :; }
            eval "$1"
            print_closing_hints "$INST" 0 0 ""
        ' _ "${unit_rest%%|*}" 2>&1)
        case "$lacks $lacks_out" in
            *"Do NOT prefix"*|*uninstall.sh*|"-x "*"freenet' network"*) got="wrong advice" ;;
            *"  sudo rm '/opt/My Apps/freenet' '/opt/My Apps/fdev'"*) got="rm" ;;
            *"  sudo '/opt/My Apps/freenet' uninstall"*) got=uninstall ;;
            *) got=neither ;;
        esac
        check_eq "print_closing_hints (sudo sh, user lacks $lacks): how to uninstall ($unit_name)" "${unit_rest#*|}" "$got"
    done
done
# The unit holds a resolved path; the install dir may be a symlink or end in a slash.
mkdir -p "$TEST_TMP/same/real"
: > "$TEST_TMP/same/real/freenet"
ln -s real "$TEST_TMP/same/link"
for same_dir in link real/; do
    # shellcheck disable=SC2016
    same_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" SAME="$TEST_TMP/same" sh -eu -c '
        . "$INSTALL"
        SUDO_USER=alice
        is_root() { return 0; }
        sudo() { return 1; }
        existing_system_unit_binary() { echo "$SAME/real/freenet"; }
        print_closing_hints "$SAME/$1" 0 0 ""
    ' _ "$same_dir" 2>&1)
    case "$same_out" in
        *"  sudo $TEST_TMP/same/$same_dir/freenet uninstall"*) pass "print_closing_hints (sudo sh, install dir $same_dir): uninstalls the service that runs this binary" ;;
        *) fail "print_closing_hints (sudo sh, install dir $same_dir): uninstalls the service that runs this binary" "got: $same_out" ;;
    esac
done
# Not root, whatever SUDO_USER says: the usual hints, and no call of sudo.
# shellcheck disable=SC2016
lacks_out=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
    . "$INSTALL"
    SUDO_USER=bob
    is_root() { return 1; }
    sudo() { echo "called sudo"; return 1; }
    print_closing_hints /opt/fn 0 0 ""
' 2>&1)
case "$lacks_out" in
    *"called sudo"*|*"sudo rm"*) fail "print_closing_hints (not root, SUDO_USER set): usual hints" "got: $lacks_out" ;;
    *"/opt/fn/freenet network"*"/opt/fn/freenet uninstall"*"Do NOT prefix"*) pass "print_closing_hints (not root, SUDO_USER set): usual hints" ;;
    *) fail "print_closing_hints (not root, SUDO_USER set): usual hints" "got: $lacks_out" ;;
esac
# As root, no runit or OpenRC `service install` command even if alice can run the
# binary (she may not be able to update it), and none from a root login, where the
# binary refuses it.
for init in runit openrc; do
    for root_case in "sudo sh|sudo() { return 0; }|$rerun_as_alice" \
        "root login|unset SUDO_USER|log in as the non-root user*curl -fsSL https://freenet.org/install.sh | sh" \
        "root ran sudo|SUDO_USER=root|log in as the non-root user*curl -fsSL https://freenet.org/install.sh | sh"; do
        root_name=${root_case%%|*} root_rest=${root_case#*|}
        root_want=${root_rest#*|}
        run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; SYS_RC=3; $PACKAGED
            $SUDO_SH; $ROOT_BIN; $NO_SYSTEMD { echo $init; }; ${root_rest%%|*}" inactive 0 y
        # shellcheck disable=SC2254  # root_want is a pattern
        case "$svc_out" in
            *"/freenet service install"*) fail "main ($init, $root_name): says to re-run the installer" "got: $svc_out" ;;
            *$root_want*"/inst/freenet uninstall"*) pass "main ($init, $root_name): says to re-run the installer" ;;
            *) fail "main ($init, $root_name): says to re-run the installer" "got: $svc_out" ;;
        esac
    done
done
# dash's echo would turn the \n in this name into a line break.
# shellcheck disable=SC2016
run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; SYS_RC=3; $PACKAGED; $SUDO_SH; $ROOT_BIN"'
    SUDO_USER="DOM\nick"' inactive 1 n
case "$svc_out" in
    *"re-run the installer as"*"'DOM\nick' WITHOUT sudo:"*"'DOM\nick' cannot uninstall"*) pass "main (sudo sh): prints a user name with a backslash as it is" ;;
    *) fail "main (sudo sh): prints a user name with a backslash as it is" "got: $svc_out" ;;
esac
# `curl | doas sh` is the same as with sudo, but every hint says doas, and commands
# run as the user go through su. sudo is not installed.
# shellcheck disable=SC2016
DOAS_SH="$SUDO_SH"'; unset SUDO_USER; DOAS_USER=alice; su() { return 0; }
    sudo() { echo "called sudo $*"; return 127; }
    has_cmd() { [ "$1" != sudo ] && command -v "$1" >/dev/null 2>&1; }'
# shellcheck disable=SC2016
DOAS_ROOT_BIN="$ROOT_BIN"'
    sudo() { echo "called sudo $*"; return 127; }
    su() { case "$*" in *"test -x"*) return 1 ;; esac; }'
# Fields: name, stubs, the calls that answer y makes, a pattern the output must match.
for how in FREENET_NO_SERVICE=1 "answer n" "answer y"; do
    no_service=0 answer=${how#answer }
    [ "$how" != FREENET_NO_SERVICE=1 ] || no_service=1
    # shellcheck disable=SC2016
    for doas_case in \
        "root's binary|$DOAS_ROOT_BIN||'alice' WITHOUT doas:*  doas rm INST/freenet INST/fdev" \
        "root's binary, openrc|$DOAS_ROOT_BIN; $NO_SYSTEMD { echo openrc; }||'alice' WITHOUT doas:*  doas rm INST/freenet INST/fdev" \
        "root's binary, sudo installed too|$DOAS_ROOT_BIN; has_cmd() { [ \"\$1\" = sudo ] || command -v \"\$1\" >/dev/null 2>&1; }||'alice' WITHOUT doas:*  doas rm INST/freenet INST/fdev" \
        "openrc, existing service|OTHER_UNIT=; $NO_SYSTEMD { echo openrc; }; has_openrc_service() { return 0; }||  doas INST/freenet service restart*  doas INST/freenet uninstall" \
        "runit, existing service|OTHER_UNIT=; $NO_SYSTEMD { echo runit; }; has_runit_service() { return 0; }||  doas INST/freenet service restart*  doas INST/freenet uninstall" \
        "user service|OTHER_UNIT=||'alice' already has a Freenet user service. This run used doas*WITHOUT doas:" \
        "packaged system service|rm \"\$ALICE_UNIT_FILE\"||  doas systemctl start freenet" \
        "stopped system service|OTHER_UNIT=; $ALICE_UNIT; existing_system_unit_user() { echo bob; }||run this as 'bob'" \
        "no service|OTHER_UNIT=; rm \"\$ALICE_UNIT_FILE\"|bin-install,bin-start|INST/freenet uninstall"; do
        doas_name=${doas_case%%|*} doas_want=${doas_case##*|}
        doas_rest=${doas_case#*|} doas_rest=${doas_rest%|*}
        doas_calls=${doas_rest##*|} doas_stubs=${doas_rest%|*}
        [ "$answer" = y ] || doas_calls=""
        run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; OTHER_UNIT='$OTHER_UNIT'; SYS_RC=3; $PACKAGED
            $DOAS_SH; $doas_stubs" inactive "$no_service" "$answer"
        check_eq "main ($how, doas sh): sets up the services it does with sudo ($doas_name)" "$doas_calls rc=0" "$svc_calls rc=$svc_rc"
        # shellcheck disable=SC2254  # doas_want is a pattern
        case "$(printf '%s\n' "$svc_out" | sed "s|$svc_dir/inst|INST|g")" in
            *sudo*) fail "main ($how, doas sh): says what works with doas ($doas_name)" "names sudo: $svc_out" ;;
            *$doas_want*) pass "main ($how, doas sh): says what works with doas ($doas_name)" ;;
            *) fail "main ($how, doas sh): says what works with doas ($doas_name)" "got: $svc_out" ;;
        esac
    done
done
# Which user a root run counts as: sudo's first, as in the binary, and DOAS_USER
# only as root.
for who_case in "SUDO_USER=bob; DOAS_USER=alice|0|bob sudo" "DOAS_USER=alice|0|alice doas" \
    "DOAS_USER=root|0|none sudo" "DOAS_USER=alice|1|none sudo" ":|0|none sudo"; do
    who_rest=${who_case#*|}
    # shellcheck disable=SC2016
    who_got=$(FREENET_INSTALL_SH_LIB=1 INSTALL="$INSTALL" sh -eu -c '
        . "$INSTALL"; eval "$1"; NOT_ROOT=$2
        is_root() { return "$NOT_ROOT"; }
        note_doas_user
        echo "${SUDO_USER:-none} $root_via"' _ "${who_case%%|*}" "${who_rest%%|*}" 2>&1)
    check_eq "note_doas_user (${who_case%%|*}, is_root=${who_rest%%|*})" "${who_rest#*|}" "$who_got"
done
# A first install of the user service that fails after writing its unit: that is
# no existing service, and a system service may work where this one did not.
# shellcheck disable=SC2016
run_main_service "FAKE_BIN_FAIL=install; $REAL_SETUP"'
    has_user_unit() { grep -q bin-install "$SVC_DIR/calls"; }
    has_cmd() { [ "$1" = systemctl ]; }' inactive 0 y
check_eq "main: a failed first user service install does not fail the run" "bin-install rc=0" "$svc_calls rc=$svc_rc"
case "$svc_out" in
    *"already has a user service"*) fail "main: a failed first user service install still names both commands" "got: $svc_out" ;;
    *"freenet service install --system"*"freenet service install"*) pass "main: a failed first user service install still names both commands" ;;
    *) fail "main: a failed first user service install still names both commands" "got: $svc_out" ;;
esac
# shellcheck disable=SC2016
run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP"'
    has_user_unit() { return 1; }
    other_system_unit() { echo /usr/lib/systemd/system/freenet.service; }' active 0 y
check_eq "main: a stopped user service is started again beside a packaged system service" "stop,start rc=0" "$svc_calls rc=$svc_rc"
run_main_service 'setup_service() { print_service_running system start; }' active 0 y
check_eq "main: no user service start beside a system service that was started" "stop rc=0" "$svc_calls rc=$svc_rc"

# ── main() on macOS: a loaded launchd agent runs the new version afterwards ──
# The agent exits 0 on SIGTERM and launchd does not restart a clean exit, so the
# installer must not stop it. It stays up until one restart at the end, done by
# the new binary (the old one in this harness logs nothing).
#   $AGENT_DOMAIN: launchd domain that has the agent (gui or user), or none
# shellcheck disable=SC2016
MAC_SETUP='detect_os() { echo macos; }
    mkdir -p "$HOME/Library/LaunchAgents"
    : > "$HOME/Library/LaunchAgents/org.freenet.node.plist"
    has_cmd() { [ "$1" != systemctl ] && command -v "$1" >/dev/null 2>&1; }
    launchctl() {
        case "$*" in
            "print $AGENT_DOMAIN/$(id -u)/org.freenet.node") return 0 ;;
            print*) return 113 ;;
            *) echo "launchctl-$1" >> "$SVC_DIR/calls" ;;
        esac
    }'
for how in FREENET_NO_SERVICE=1 "answer n" "answer y"; do
    no_service=0 answer=${how#answer } installs=""
    case "$how" in
        FREENET_NO_SERVICE=1) no_service=1 ;;
        "answer y") installs="bin-install," ;;
    esac

    run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; AGENT_DOMAIN=gui; $MAC_SETUP" inactive "$no_service" "$answer"
    check_eq "main (macOS, $how): a loaded agent is restarted once, never stopped" "${installs}bin-restart rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"NOT running under a service manager"*|*"To run Freenet manually"*|*"Stopping service"*|*"Start it with"*)
            fail "main (macOS, $how): reports the restart" "got: $svc_out" ;;
        *"Service restarted!"*"Freenet service started."*) pass "main (macOS, $how): reports the restart" ;;
        *) fail "main (macOS, $how): reports the restart" "got: $svc_out" ;;
    esac

    run_main_service "FAKE_BIN_FAIL=restart; $REAL_SETUP; AGENT_DOMAIN=gui; $MAC_SETUP" inactive "$no_service" "$answer"
    check_eq "main (macOS, $how): a failed restart does not fail the install" "${installs}bin-restart rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"Service restarted!"*|*"Freenet service started."*|*"To run Freenet manually"*)
            fail "main (macOS, $how): a failed restart prints the command" "got: $svc_out" ;;
        *"Could not restart"*"freenet service restart"*) pass "main (macOS, $how): a failed restart prints the command" ;;
        *) fail "main (macOS, $how): a failed restart prints the command" "got: $svc_out" ;;
    esac

    # `freenet service restart` loads the agent only into the desktop session,
    # which may not exist, so it could leave this agent down.
    run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; AGENT_DOMAIN=user; $MAC_SETUP" inactive "$no_service" "$answer"
    check_eq "main (macOS, $how): an agent outside the desktop session is left running" "${installs%,} rc=0" "$svc_calls rc=$svc_rc"
    case "$svc_out" in
        *"NOT running under a service manager"*|*"To run Freenet manually"*|*"Freenet service started."*)
            fail "main (macOS, $how): says how to restart that agent" "got: $svc_out" ;;
        *"  launchctl kickstart -k user/$(id -u)/org.freenet.node"*) pass "main (macOS, $how): says how to restart that agent" ;;
        *) fail "main (macOS, $how): says how to restart that agent" "got: $svc_out" ;;
    esac

    run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; AGENT_DOMAIN=none; $MAC_SETUP" inactive "$no_service" "$answer"
    check_eq "main (macOS, $how): nothing is restarted when no agent is loaded" "${installs%,} rc=0" "$svc_calls rc=$svc_rc"
    case "$how:$svc_out" in
        "answer y:"*"Service installed. Start it with:"*|FREENET*"NOT running under a service manager"*|"answer n:"*"NOT running under a service manager"*)
            pass "main (macOS, $how): keeps the hints for a Mac without an agent" ;;
        *) fail "main (macOS, $how): keeps the hints for a Mac without an agent" "got: $svc_out" ;;
    esac
done
# Without its plist, `service restart` could not load the agent again.
run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; AGENT_DOMAIN=gui; $MAC_SETUP
    rm \"\$HOME/Library/LaunchAgents/org.freenet.node.plist\"" inactive 1 n
check_eq "main (macOS): an agent without a plist is left running" " rc=0" "$svc_calls rc=$svc_rc"
case "$svc_out" in
    *"  launchctl kickstart -k gui/$(id -u)/org.freenet.node"*) pass "main (macOS): says how to restart an agent without a plist" ;;
    *) fail "main (macOS): says how to restart an agent without a plist" "got: $svc_out" ;;
esac
run_main_service "FAKE_BIN_FAIL=install; $REAL_SETUP; AGENT_DOMAIN=gui; $MAC_SETUP" inactive 0 y
check_eq "main (macOS): a failed service install still restarts the loaded agent" "bin-install,bin-restart rc=0" "$svc_calls rc=$svc_rc"
run_main_service "FAKE_BIN_FAIL=none; $REAL_SETUP; AGENT_DOMAIN=gui; $MAC_SETUP; mv() { return 1; }" inactive 0 y
check_eq "main (macOS): a failed mv leaves the agent running" " rc=1" "$svc_calls rc=$svc_rc"
rm -rf "$MAINSVC_TMP"

echo
if [ "$fails" -eq 0 ]; then
    echo "All install.sh smoke tests passed."
    exit 0
else
    echo "${fails} test(s) failed."
    exit 1
fi
