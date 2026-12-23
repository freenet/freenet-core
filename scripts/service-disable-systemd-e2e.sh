#!/usr/bin/env bash
# End-to-end test of `freenet service disable --system` under real systemd.
#
#   sudo scripts/service-disable-systemd-e2e.sh <freenet binary under test>
#
# Installs the latest release (or FREENET_E2E_VERSION, without `v`) as a system
# service for a new user, then checks with the binary under test that `disable`
# keeps that node off and `enable` brings it back, also when a drop-in
# (`systemctl edit freenet`) moves the node's config directory. The node is a
# release because a debug build has another default config directory.
#
# It creates a user and a system service, so it only runs in a container or on
# a GitHub Actions runner. The runit counterpart is in install-e2e-linux.sh.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
CLI=$(readlink -f "$1")
E2E_USER=fnsvc
BIN=/home/$E2E_USER/.local/bin/freenet
MARKER=/home/$E2E_USER/.config/freenet/daemon-disabled
DROPIN=/etc/systemd/system/freenet.service.d/e2e.conf
FAILED=0

if [ "${GITHUB_ACTIONS:-}" != true ] && ! systemd-detect-virt --quiet --container; then
    echo "Refusing to run outside a container or a GitHub Actions runner." >&2
    exit 2
fi

log() { printf '\n=== %s ===\n' "$*"; }
fail() {
    printf '::error::%s\n' "$*"
    FAILED=1
}
as_user() { sudo -u "$E2E_USER" -H env PATH=/usr/local/bin:/usr/bin:/bin "$@"; }
client_api_up() { curl -s -o /dev/null http://127.0.0.1:7509/; }
wait_up() {
    for _ in $(seq 120); do
        if client_api_up; then return 0; fi
        sleep 1
    done
    return 1
}
# The unit is active, its node says in its log that it is disabled, and the
# client API port is closed. $1: `disabled` log lines before the command.
disabled_lines() { cat "/home/$E2E_USER"/.local/state/freenet/*.log 2>/dev/null | grep -cF 'daemon is DISABLED' || true; }
wait_parked() {
    for _ in $(seq 60); do
        if [ "$(disabled_lines)" -gt "$1" ] && systemctl is-active --quiet freenet && ! client_api_up; then
            return 0
        fi
        sleep 1
    done
    return 1
}
# Run the binary under test; its output is in $out and its status in $rc.
cli() {
    # The unit allows 5 starts in 120s, fewer than this test needs.
    systemctl reset-failed freenet 2>/dev/null || true
    rc=0
    out=$("$CLI" "$@" 2>&1) || rc=$?
    printf '$ freenet %s\n%s\n(exit %s)\n' "$*" "$out" "$rc"
}
check_owner() {
    owner=$(stat -c %U "$1" 2>/dev/null || echo missing)
    [ "$owner" = "$E2E_USER" ] || fail "marker $1: owner is '$owner', expected $E2E_USER"
}

log "Install the release as a system service"
useradd -m -s /bin/bash "$E2E_USER"
as_user env FREENET_VERSION="${FREENET_E2E_VERSION:-}" sh < "$SCRIPT_DIR/install.sh"
# `service install` takes the service account from SUDO_USER.
SUDO_USER=$E2E_USER "$BIN" service install --system
systemctl start freenet
wait_up || { fail "the release node did not start"; exit 1; }

log "disable, status and enable"
before=$(disabled_lines)
cli service disable --system
[ "$rc" -eq 0 ] || fail "disable exited $rc"
check_owner "$MARKER"
[ ! -e /root/.config/freenet/daemon-disabled ] || fail "disable wrote a marker for root"
wait_parked "$before" || fail "the node is not parked after disable"
cli service status --system
grep -qF DISABLED <<<"$out" || fail "status does not say the node is disabled"
cli service enable --system
[ "$rc" -eq 0 ] || fail "enable exited $rc"
[ ! -e "$MARKER" ] || fail "enable left the marker"
wait_up || fail "the node did not come back after enable"

log "A drop-in that moves the config directory"
MOVED=/srv/freenet-e2e
install -d -o "$E2E_USER" -m 0700 "$MOVED"
install -d "$(dirname "$DROPIN")"
printf '[Service]\nExecStart=\nExecStart=%s network \\\n    --config-dir %s\n' "$BIN" "$MOVED" >"$DROPIN"
systemctl daemon-reload
systemctl reset-failed freenet 2>/dev/null || true
systemctl restart freenet
wait_up || fail "the node did not start with the drop-in"
pid=$(systemctl show freenet -p MainPID --value)
cli service disable --system
[ "$rc" -ne 0 ] || fail "disable succeeded although the node reads another directory"
grep -qF -- '--config-dir <DIR>' <<<"$out" || fail "disable does not say how to name the directory"
[ ! -e "$MARKER" ] || fail "disable wrote a marker the node does not read"
[ "$(systemctl show freenet -p MainPID --value)" = "$pid" ] || fail "the refused disable restarted the node"
before=$(disabled_lines)
cli --config-dir "$MOVED" service disable --system
[ "$rc" -eq 0 ] || fail "disable with --config-dir exited $rc"
check_owner "$MOVED/daemon-disabled"
wait_parked "$before" || fail "the node is not parked after disable with --config-dir"
grep -qF -- "--config-dir $MOVED service enable --system" <<<"$out" || fail "disable suggests an enable command without the directory"
cli --config-dir "$MOVED" service enable --system
[ "$rc" -eq 0 ] || fail "enable with --config-dir exited $rc"
[ ! -e "$MOVED/daemon-disabled" ] || fail "enable with --config-dir left the marker"
wait_up || fail "the node did not come back after enable with --config-dir"

log "The same through a variable"
# shellcheck disable=SC2016  # systemd expands it, not this shell
printf '[Service]\nEnvironment="FREENET_OPTS=--config-dir %s"\nExecStart=\nExecStart=%s network $FREENET_OPTS\n' "$MOVED" "$BIN" >"$DROPIN"
systemctl daemon-reload
cli service disable --system
[ "$rc" -ne 0 ] || fail "disable succeeded although a variable moves the node's directory"
[ ! -e "$MARKER" ] || fail "disable wrote a marker the node does not read"
cli --config-dir /srv/freenet-typo service disable --system
[ "$rc" -ne 0 ] || fail "disable succeeded for a directory that does not exist"
[ ! -e /srv/freenet-typo ] || fail "disable created a mistyped directory"

if [ "$FAILED" -ne 0 ]; then
    systemctl status freenet --no-pager || true
    exit 1
fi
printf '\nPASSED: service disable --system under systemd\n'
