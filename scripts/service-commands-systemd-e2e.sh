#!/usr/bin/env bash
# End-to-end test of the `freenet service` commands and `freenet uninstall` on
# Linux with systemd, for both services install.sh can set up there:
#
#   sudo scripts/service-commands-systemd-e2e.sh <freenet binary under test> <user|system>
#
#   user    what install.sh sets up for a user who cannot use sudo: a unit of
#           the user's own systemd, which every command must find without root.
#   system  what it sets up for a user who can: a system-wide unit that runs
#           as that user. The commands are run with sudo and, except for
#           `service install`, without `--system`: they must find it themselves.
#
# A command that reports success proves nothing here (backlog #707: `service
# uninstall` on a Mac did, and left Freenet running), so every step looks at the
# processes, the client API port and the files.
#
# install.sh installs the latest release (or FREENET_E2E_VERSION, without `v`)
# and its service. Then the binary under test replaces it and does the rest. It
# must be built with debug assertions OFF (a debug build has other default
# directories) and FREENET_GIT_IS_DIRTY=1 (so that it does not update itself).
#
# `service disable --system` has its own test, service-disable-systemd-e2e.sh.
#
# It creates a user and a service, so it only runs in a container or on a
# GitHub Actions runner.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=scripts/update-past-rate-limit.sh
source "$SCRIPT_DIR/update-past-rate-limit.sh"
UNDER_TEST=$(readlink -f "$1")
MODE=$2
E2E_USER=fncmd
E2E_HOME=/home/$E2E_USER
BIN=$E2E_HOME/.local/bin/freenet
DATA=$E2E_HOME/.local/share/freenet
CONFIG=$E2E_HOME/.config/freenet
LOGS=$E2E_HOME/.local/state/freenet
CACHE=$E2E_HOME/.cache/freenet

case "$MODE" in
    user)
        UNIT=$E2E_HOME/.config/systemd/user/freenet.service
        WANTS=$E2E_HOME/.config/systemd/user/default.target.wants/freenet.service
        ;;
    system)
        UNIT=/etc/systemd/system/freenet.service
        WANTS=/etc/systemd/system/multi-user.target.wants/freenet.service
        ;;
    *)
        echo "usage: $0 <freenet binary> <user|system>" >&2
        exit 2
        ;;
esac

if [ "${GITHUB_ACTIONS:-}" != true ] && ! systemd-detect-virt --quiet --container; then
    echo "Refusing to run outside a container or a GitHub Actions runner." >&2
    exit 2
fi

log() { printf '\n=== %s ===\n' "$*"; }
ok() { printf 'ok - %s\n' "$*"; }
# Each step needs the one before it, so the first failure ends the test.
fail() {
    printf '::error::%s\n' "$*"
    pgrep -af freenet || true
    unit_ctl status freenet --no-pager || true
    # What the node itself printed, for example why it did not start.
    journalctl --no-pager -t freenet -n 60 || true
    ls -la "$UNIT" "$WANTS" "$DATA" "$CONFIG" "$LOGS" 2>&1 || true
    tail -n 40 "$LOGS"/*.log 2>/dev/null || true
    exit 1
}

# As in the user's own login session, which is where XDG_RUNTIME_DIR comes from.
as_user() {
    runuser -u "$E2E_USER" -- env -i HOME="$E2E_HOME" USER="$E2E_USER" LOGNAME="$E2E_USER" \
        SHELL=/bin/bash PATH=/usr/local/bin:/usr/bin:/bin XDG_RUNTIME_DIR="/run/user/$(id -u "$E2E_USER")" "$@"
}
unit_ctl() {
    if [ "$MODE" = user ]; then as_user systemctl --user "$@"; else systemctl "$@"; fi
}
# Run the installed freenet the way this kind of install needs. Its output is in
# $out, its exit status in $rc.
cli() {
    # The unit allows 5 starts in 120s, fewer than this test needs.
    unit_ctl reset-failed freenet 2>/dev/null || true
    rc=0
    if [ "$MODE" = user ]; then
        out=$(as_user "$BIN" "$@" 2>&1 </dev/null) || rc=$?
    else
        out=$(as_user sudo "$BIN" "$@" 2>&1 </dev/null) || rc=$?
    fi
    printf '$ freenet %s\n%s\n(exit %s)\n' "$*" "$out" "$rc"
}
cli_ok() {
    cli "$@"
    [ "$rc" -eq 0 ] || fail "freenet $* exited $rc"
}
# As sudo would run it for the user, who in `user` mode may not use sudo.
with_sudo() {
    rc=0
    out=$(env -i HOME=/root USER=root SUDO_USER="${SUDO_USER_NAME:-$E2E_USER}" PATH=/usr/sbin:/usr/bin:/sbin:/bin \
        "$BIN" "$@" 2>&1 </dev/null) || rc=$?
    printf '# freenet %s\n%s\n(exit %s)\n' "$*" "$out" "$rc"
}
# As the user, without root.
without_sudo() {
    rc=0
    out=$(as_user "$BIN" "$@" 2>&1 </dev/null) || rc=$?
    printf '$ freenet %s\n%s\n(exit %s)\n' "$*" "$out" "$rc"
}
# $1: how to run it: cli, with_sudo or without_sudo.
update_ok() {
    update_past_rate_limit "$1" update --force
    [ "$rc" -eq 0 ] || fail "freenet update --force ($1) exited $rc"
}
# $1: what the refusal must say.
refused_with_sudo() {
    local advice=$1
    shift
    with_sudo "$@"
    [ "$rc" -ne 0 ] || fail "with sudo, freenet $* claims success"
    grep -qF "$advice" <<<"$out" || fail "with sudo, freenet $* does not say what to do instead"
}
service_install() {
    if [ "$MODE" = user ]; then cli_ok service install; else cli_ok service install --system; fi
    [ -f "$UNIT" ] || fail "service install wrote no $UNIT"
    [ -L "$WANTS" ] || fail "service install did not enable the service"
}

# Every process of the user called freenet: the node, or a command.
pids() { pgrep -u "$E2E_USER" -x freenet | sort -n | xargs || true; }
# Everything that runs the installed program, under whatever name.
using_binary() {
    local exe
    for proc in /proc/[0-9]*; do
        exe=$(readlink "$proc/exe" 2>/dev/null) || continue
        if [ "${exe% (deleted)}" = "$BIN" ]; then echo "${proc#/proc/}"; fi
    done | xargs
}
client_api_up() { curl -s -o /dev/null --max-time 5 http://127.0.0.1:7509/; }
serving() { [[ "$(pids)" =~ ^[0-9]+$ ]] && client_api_up; }
wait_for() {
    local secs=$1
    shift
    for _ in $(seq "$secs"); do
        if "$@"; then return 0; fi
        sleep 1
    done
    return 1
}
must_serve() {
    wait_for 120 serving || fail "$1: there is not exactly one node, serving (pids: '$(pids)')"
    # Or must_be_gone could not see it either.
    [[ " $(using_binary) " == *" $(pids) "* ]] || fail "$1: cannot see which program pid $(pids) runs"
    ok "$1: one node runs (pid $(pids)) and serves"
}
# Gone as soon as the command returns, and still gone when systemd would have
# restarted it (RestartSec=10).
must_be_gone() {
    [ -z "$(using_binary)" ] || fail "$1: Freenet still runs (pids $(using_binary))"
    for _ in $(seq 13); do
        sleep 1
        [ -z "$(using_binary)" ] || fail "$1: Freenet came back (pids $(using_binary))"
    done
    if client_api_up; then fail "$1: something still answers on port 7509"; fi
    ok "$1: no Freenet process, and none came back"
}
must_be_unregistered() {
    if [ -e "$UNIT" ]; then fail "$1 left $UNIT"; fi
    if [ -L "$WANTS" ]; then fail "$1 left the service enabled ($WANTS)"; fi
    ok "$1: the service is no longer registered"
}
must_have_data() {
    for dir in "$DATA" "$CONFIG" "$LOGS"; do
        [ -n "$(ls -A "$dir" 2>/dev/null)" ] || fail "$1: $dir is missing or empty"
    done
    ok "$1: data, config and logs are there"
}
must_have_no_data() {
    for dir in "$DATA" "$CONFIG" "$LOGS" "$CACHE"; do
        if [ -e "$dir" ]; then fail "$1 left $dir"; fi
    done
    if [ "$MODE" = system ]; then
        [ -e /root/.local/share/freenet/e2e ] || fail "$1 deleted root's directories (#6852)"
    fi
    ok "$1: data, config, logs and cache are gone"
}
put_binary_under_test() {
    rm -f "$BIN"
    install -m 0755 -o "$E2E_USER" "$UNDER_TEST" "$BIN"
}

log "install.sh sets up a $MODE service"
[ -z "$(pgrep -x freenet || true)" ] || fail "this machine already runs Freenet"
useradd -m -s /bin/bash "$E2E_USER"
if [ "$MODE" = system ]; then
    printf '%s ALL=(ALL) NOPASSWD:ALL\n' "$E2E_USER" >"/etc/sudoers.d/$E2E_USER"
    chmod 0440 "/etc/sudoers.d/$E2E_USER"
    mkdir -p /root/.local/share/freenet
    touch /root/.local/share/freenet/e2e
fi
# A GitHub runner sets XDG_CONFIG_HOME=/home/runner/.config for every user, a
# directory only its own user can read, so Freenet could not start as another.
if [ -f /etc/environment ]; then sed -i '/^XDG_CONFIG_HOME=/d' /etc/environment; fi
# Starts the user's systemd, as logging in would.
loginctl enable-linger "$E2E_USER"
wait_for 30 test -S "/run/user/$(id -u "$E2E_USER")/bus" || fail "the user's systemd did not start"
as_user env FREENET_VERSION="${FREENET_E2E_VERSION:-}" FREENET_TELEMETRY_ENABLED=false sh <"$SCRIPT_DIR/install.sh" \
    || fail "install.sh failed"
[ -f "$UNIT" ] || fail "install.sh did not set up a $MODE service"
must_serve "after install.sh"

log "service install and restart: the binary under test takes over"
put_binary_under_test
service_install
old=$(pids)
cli_ok service restart
must_serve "after service restart"
[ "$(pids)" != "$old" ] || fail "service restart did not replace the node (pid $old)"
as_user cmp -s "/proc/$(pids)/exe" "$UNDER_TEST" || fail "the node does not run the binary under test"
cli_ok service status

log "stop and start"
cli_ok service stop
must_be_gone "after service stop"
cli service status
[ "$rc" -eq 3 ] || fail "service status exited $rc for a stopped service, expected 3"
cli_ok service start
must_serve "after service start"

# `update --force` downloads a release and puts it in place of the binary under test.
back_to_binary_under_test() {
    put_binary_under_test
    cli_ok service restart
    must_serve "after service restart"
}
must_run_the_update() { # $old: the node before `update`
    must_serve "after update"
    [ "$(pids)" != "$old" ] || fail "update left the old version running (pid $old)"
    as_user cmp -s "/proc/$(pids)/exe" "$BIN" || fail "after update the node runs another version"
    ok "update restarted the service"
    back_to_binary_under_test
}

if [ "$MODE" = system ]; then
    log "as root, service doctor and update act on the system-wide service (backlog #1010)"
    # `sudo freenet service install` without --system fails and leaves this.
    root_unit=/root/.config/systemd/user/freenet.service
    root_wants=/root/.config/systemd/user/default.target.wants/freenet.service
    install -D -m 0644 "$UNIT" "$root_unit"
    cp "$UNIT" /root/unit.expected
    # An older template, as Freenet wrote it: the hash beside it matches.
    make_stale() {
        printf '# e2e: older template\n' >>"$UNIT"
        sha256sum "$UNIT" | cut -d' ' -f1 >"${UNIT%.service}.service.hash"
        systemctl daemon-reload
    }
    must_be_refreshed() { # $1: what was done
        cmp "$UNIT" /root/unit.expected || fail "$1 did not refresh $UNIT, or changed more than it should"
        cmp "$root_unit" /root/unit.expected || fail "$1 rewrote the unit in root's home"
        if [ -L "$root_wants" ]; then fail "$1 enabled a service for root"; fi
        ok "$1 refreshed the system-wide unit only"
    }
    doctored() { # $1: how it ran; $old: the node before
        [ "$rc" -eq 0 ] || fail "service doctor $1 exited $rc"
        must_be_refreshed "service doctor $1"
        must_serve "after service doctor $1"
        [ "$(pids)" != "$old" ] || fail "service doctor $1 did not restart the node (pid $old)"
    }

    make_stale
    old=$(pids)
    cli service doctor
    doctored "with sudo"

    # The service must keep its user, not move to the administrator's account.
    useradd -m "$E2E_USER-admin"
    make_stale
    old=$(pids)
    systemctl reset-failed freenet 2>/dev/null || true
    SUDO_USER_NAME="$E2E_USER-admin" with_sudo service doctor
    doctored "with another administrator's sudo"
    userdel -r "$E2E_USER-admin" 2>/dev/null

    # Where root has a systemd of its own, and nothing names the service's user.
    loginctl enable-linger root
    wait_for 30 test -S /run/user/0/bus || fail "root's systemd did not start"
    make_stale
    old=$(pids)
    systemctl reset-failed freenet 2>/dev/null || true
    rc=0
    out=$(env -i HOME=/root USER=root LOGNAME=root XDG_RUNTIME_DIR=/run/user/0 \
        PATH=/usr/sbin:/usr/bin:/sbin:/bin "$BIN" service doctor 2>&1 </dev/null) || rc=$?
    printf 'root# freenet service doctor\n%s\n(exit %s)\n' "$out" "$rc"
    doctored "in a root login"
    loginctl disable-linger root

    # Without root it must not set up a second service for the user instead.
    old=$(pids)
    rc=0
    out=$(as_user "$BIN" service doctor 2>&1 </dev/null) || rc=$?
    printf '$ freenet service doctor\n%s\n(exit %s)\n' "$out" "$rc"
    [ "$rc" -ne 0 ] || fail "service doctor without root claims success"
    grep -qF "sudo $BIN service doctor --system" <<<"$out" || fail "service doctor does not say that it needs root"
    [ ! -e "$E2E_HOME/.config/systemd/user/freenet.service" ] || fail "service doctor installed a user service"
    [ "$(pids)" = "$old" ] || fail "service doctor without root disturbed the node"

    # Downloads a release and puts it in place of the binary under test, which
    # refreshes the unit after that.
    make_stale
    old=$(pids)
    update_ok cli
    must_be_refreshed "update"
    must_run_the_update
    rm "$root_unit" /root/unit.expected

    log "without root, update says how to restart the system-wide service (backlog #1030)"
    old=$(pids)
    update_ok without_sudo
    grep -qF "sudo $BIN service restart --system" <<<"$out" || fail "update does not say how to restart the service"
    [ "$(pids)" = "$old" ] || fail "update without root disturbed the node"
    back_to_binary_under_test
else
    log "update restarts the user's service, and with sudo says how to (backlog #1030)"
    old=$(pids)
    update_ok cli
    must_run_the_update
    old=$(pids)
    update_ok with_sudo
    grep -qF "freenet service restart  # as $E2E_USER, without sudo" <<<"$out" \
        || fail "with sudo, update does not say how to restart the user's service"
    [ "$(pids)" = "$old" ] || fail "with sudo, update disturbed the node"
    back_to_binary_under_test
fi

if [ "$MODE" = user ]; then
    log "disable, restart while disabled, enable"
    parked_lines() { cat "$LOGS"/*.log 2>/dev/null | grep -cF 'daemon is DISABLED' || true; }
    # $1: how many `disabled` lines the log had before the command.
    parked() { [ "$(parked_lines)" -gt "$1" ] && [[ "$(pids)" =~ ^[0-9]+$ ]] && ! client_api_up; }
    for command in disable restart; do
        before=$(parked_lines)
        cli_ok service "$command"
        wait_for 60 parked "$before" || fail "after service $command the node is not parked"
        ok "after service $command the node is parked"
    done
    cli service status
    grep -qF DISABLED <<<"$out" || fail "status does not say that the node is disabled"
    cli_ok service enable
    must_serve "after service enable"
fi

if [ "$MODE" = user ]; then
    log "uninstalling with sudo does not miss the user's own service (backlog #996)"
    node=$(pids)
    # $1: what was done.
    must_be_undisturbed() {
        [ -x "$BIN" ] || fail "$1 removed $BIN"
        if [ ! -f "$UNIT" ] || [ ! -L "$WANTS" ]; then fail "$1 removed the user's service"; fi
        must_have_data "after $1"
        if [ "$(pids)" != "$node" ] || ! serving; then fail "$1 disturbed the node"; fi
    }
    for command in "uninstall --purge" "uninstall --system --keep-data" "service uninstall --purge"; do
        # shellcheck disable=SC2086 # the command is several words
        refused_with_sudo "as $E2E_USER, without sudo" $command
        must_be_undisturbed "sudo freenet $command"
    done
    refused_with_sudo "without sudo or --system" uninstall --system --purge
    must_be_undisturbed "sudo freenet uninstall --system --purge"
    # `sudo freenet service install` without --system leaves this behind.
    install -D -m 0644 "$UNIT" /root/.config/systemd/user/freenet.service
    refused_with_sudo "as $E2E_USER, without sudo" uninstall --purge
    rm /root/.config/systemd/user/freenet.service
    must_be_undisturbed "sudo freenet uninstall with a unit in root's home"

    # Beside a system-wide service, which only root can remove.
    system_unit=/etc/systemd/system/freenet.service
    printf '[Service]\nUser=%s\nExecStart=/bin/true\n' "$E2E_USER" >"$system_unit"
    systemctl daemon-reload
    refused_with_sudo "First run \`freenet service uninstall --keep-data\` as $E2E_USER" uninstall --purge
    [ -f "$system_unit" ] || fail "the refused command removed $system_unit"
    must_be_undisturbed "sudo freenet uninstall beside a system-wide service"
    with_sudo service uninstall --system --keep-data
    [ "$rc" -eq 0 ] || fail "cannot remove just the system-wide service"
    [ ! -e "$system_unit" ] || fail "service uninstall --system left $system_unit"
    must_be_undisturbed "removing the system-wide service"
    ok "with sudo, the user's own service is never missed"
fi

if [ "$MODE" = user ]; then
    log "uninstalling as root with the user's HOME, as after su -m (backlog #1019)"
    # Root has a service of its own, so that `systemctl --user stop` succeeds.
    root_unit=/root/.config/systemd/user/freenet.service
    as_root() { env -i HOME="$1" USER=root PATH=/usr/sbin:/usr/bin:/sbin:/bin XDG_RUNTIME_DIR=/run/user/0 "${@:2}"; }
    root_service_pid() { as_root /root systemctl --user show -p MainPID --value freenet; }
    loginctl enable-linger root
    wait_for 30 test -S /run/user/0/bus || fail "root's systemd did not start"
    mkdir -p "${root_unit%/*}"
    printf '[Service]\nExecStart=/bin/sleep infinity\n' >"$root_unit"
    as_root /root systemctl --user daemon-reload
    as_root /root systemctl --user start freenet || fail "root's own service did not start"
    root_pid=$(root_service_pid)
    [ "$root_pid" -gt 0 ] || fail "root's own service does not run"
    # $1: what ran; its output is in $out, its exit status in $rc.
    must_refuse_home() {
        printf '# %s\n%s\n(exit %s)\n' "$1" "$out" "$rc"
        [ "$rc" -ne 0 ] || fail "$1 claims success with the HOME of $E2E_USER"
        grep -qF "user with ID $(id -u "$E2E_USER")" <<<"$out" || fail "$1 does not say whose service it is"
        [ "$(root_service_pid)" = "$root_pid" ] || fail "$1 stopped root's own service"
        must_be_undisturbed "$1"
    }
    for command in "uninstall --purge" "service uninstall --purge" "service uninstall --keep-data"; do
        rc=0
        # shellcheck disable=SC2086 # the command is several words
        out=$(as_root "$E2E_HOME" "$BIN" $command 2>&1 </dev/null) || rc=$?
        must_refuse_home "freenet $command"
    done
    rc=0
    out=$(as_root "$E2E_HOME" FREENET_ALLOW_ROOT=1 sh -s -- --purge --yes <"$SCRIPT_DIR/uninstall.sh" 2>&1) || rc=$?
    must_refuse_home "uninstall.sh --purge"
    # Or the files, if the unit belongs to someone else than the home directory.
    chown nobody "$E2E_HOME"
    rc=0
    out=$(as_root "$E2E_HOME" "$BIN" uninstall --purge 2>&1 </dev/null) || rc=$?
    chown "$E2E_USER" "$E2E_HOME"
    must_refuse_home "freenet uninstall --purge, in a home that nobody owns,"
    ok "as root with the user's HOME, neither service is touched"
fi

log "service uninstall --keep-data, and installing again"
must_have_data "before service uninstall"
cli_ok service uninstall --keep-data
must_be_gone "after service uninstall"
must_be_unregistered "service uninstall"
must_have_data "after service uninstall --keep-data"
if [ "$MODE" = user ]; then
    refused_with_sudo "To keep those files" uninstall --purge
    must_have_data "after sudo freenet uninstall without a service"
    [ -x "$BIN" ] || fail "the refused command removed $BIN"
fi
service_install
cli_ok service start
must_serve "after installing the service again"

if [ "$MODE" = user ]; then
    log "uninstalling without a connection to the user's systemd, as after su or in cron"
    must_refuse() { # $1: what ran; its output is in $out, its exit status in $rc
        printf '$ %s\n%s\n(exit %s)\n' "$1" "$out" "$rc"
        [ "$rc" -ne 0 ] || fail "$1 reported success, but it cannot stop the service"
        grep -qF "XDG_RUNTIME_DIR=/run/user/$(id -u "$E2E_USER")" <<<"$out" || fail "$1 does not say what to do"
        { [ "$(pids)" = "$node" ] && serving; } || fail "$1: the node (pid $node) does not run as before (pids: '$(pids)')"
        { [ -f "$UNIT" ] && [ -L "$WANTS" ] && [ -e "$BIN" ]; } || fail "$1 removed the service or the binary"
        must_have_data "after the refused $1"
    }
    node=$(pids)
    for command in "service uninstall --purge" "uninstall --purge"; do
        rc=0
        # shellcheck disable=SC2086  # a command and its arguments
        out=$(as_user env -u XDG_RUNTIME_DIR "$BIN" $command 2>&1 </dev/null) || rc=$?
        must_refuse "freenet $command"
    done
    rc=0
    out=$(as_user env -u XDG_RUNTIME_DIR sh -s -- --purge --yes <"$SCRIPT_DIR/uninstall.sh" 2>&1) || rc=$?
    must_refuse "uninstall.sh --purge"
fi

log "service uninstall --purge"
cli_ok service uninstall --purge
must_be_gone "after service uninstall --purge"
must_be_unregistered "service uninstall --purge"
must_have_no_data "service uninstall --purge"
cli_ok service uninstall --keep-data
grep -qF "No Freenet service was installed" <<<"$out" || fail "service uninstall does not say that there was no service"

if [ "$MODE" = user ]; then
    log "purge while a node that was started by hand runs"
    as_user "$BIN" network >/dev/null 2>&1 &
    must_serve "started by hand"
    by_hand=$(pids)
    for command in "service uninstall" uninstall; do
        # shellcheck disable=SC2086 # two words
        cli $command --purge
        [ "$rc" -ne 0 ] || fail "$command --purge reported success while a node runs"
        grep -qxF "  pid $by_hand: $BIN network" <<<"$out" || fail "$command --purge did not name the node"
        [ "$(pids)" = "$by_hand" ] || fail "$command --purge stopped the node"
        must_have_data "after the refused $command --purge"
        [ -x "$BIN" ] || fail "the refused $command --purge deleted $BIN"
    done
    # The script removes the program first, but must leave the data too.
    rc=0
    out=$(as_user sh -s -- --purge --yes <"$SCRIPT_DIR/uninstall.sh" 2>&1) || rc=$?
    printf '%s\n(exit %s)\n' "$out" "$rc"
    [ "$rc" -ne 0 ] || fail "uninstall.sh --purge reported success while a node runs"
    grep -qxF "  pid $by_hand: $BIN network" <<<"$out" || fail "uninstall.sh --purge did not name the node"
    [ "$(pids)" = "$by_hand" ] || fail "uninstall.sh --purge stopped the node"
    must_have_data "after the refused uninstall.sh --purge"
    put_binary_under_test
    kill "$by_hand"
    wait_for 60 test ! -e "/proc/$by_hand" || fail "the node did not stop"
    cli_ok service uninstall --purge
    must_have_no_data "service uninstall --purge once the node has stopped"
fi

log "freenet uninstall --purge"
service_install
cli_ok service start
must_serve "after a purge and a new install"
must_have_data "before freenet uninstall"
if [ "$MODE" = system ]; then
    # `sudo freenet service install` without --system fails and leaves this,
    # which must not be taken for the service to remove (backlog #996).
    install -D -m 0644 "$UNIT" /root/.config/systemd/user/freenet.service
fi
cli_ok uninstall --purge
must_be_gone "after freenet uninstall --purge"
must_be_unregistered "freenet uninstall --purge"
must_have_no_data "freenet uninstall --purge"
[ ! -e "$BIN" ] || fail "freenet uninstall left $BIN"

# The script only handles a user service: for a system service it prints the
# commands to run (scripts/test-uninstall-sh.sh checks those).
if [ "$MODE" = user ]; then
    log "scripts/uninstall.sh --purge"
    put_binary_under_test
    service_install
    cli_ok service start
    must_serve "before uninstall.sh"
    must_have_data "before uninstall.sh"
    as_user sh -s -- --purge --yes <"$SCRIPT_DIR/uninstall.sh" || fail "uninstall.sh failed"
    must_be_gone "after uninstall.sh --purge"
    must_be_unregistered "uninstall.sh"
    must_have_no_data "uninstall.sh --purge"
    [ ! -e "$BIN" ] || fail "uninstall.sh left $BIN"

    # The service cannot run then, so this must not be refused.
    log "service uninstall when the user's systemd is not running"
    put_binary_under_test
    service_install
    loginctl disable-linger "$E2E_USER"
    systemctl stop "user@$(id -u "$E2E_USER").service"
    wait_for 30 test ! -e "/run/user/$(id -u "$E2E_USER")" || fail "the user's systemd did not stop"
    # Root can do it too then, and must leave its own service alone.
    cp -p "$UNIT" /tmp/unit
    as_root "$E2E_HOME" "$BIN" service uninstall --keep-data </dev/null || fail "root cannot uninstall a service that cannot run"
    [ ! -e "$UNIT" ] || fail "service uninstall as root left $UNIT"
    [ "$(root_service_pid)" = "$root_pid" ] || fail "service uninstall as root stopped root's own service"
    cp -p /tmp/unit "$UNIT"
    cli_ok service uninstall --purge
    must_be_gone "after service uninstall without the user's systemd"
    [ ! -e "$UNIT" ] || fail "service uninstall left $UNIT"
    must_have_no_data "service uninstall without the user's systemd"
fi

printf '\nPASSED: service commands on a systemd %s service\n' "$MODE"
