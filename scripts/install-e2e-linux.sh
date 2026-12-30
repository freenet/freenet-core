#!/usr/bin/env bash
# End-to-end test of scripts/install.sh on Linux distributions that systemd
# did not boot (backlog item from the 2026-12-19 fresh-container journey audit,
# #5125). Run by .github/workflows/install-e2e-linux.yml; runs the same way on
# any host with Docker:
#
#   scripts/install-e2e-linux.sh <void|alpine|devuan>
#
# Each run starts a fresh container, installs releases with the installer from
# this checkout (piped to sh, as `curl ... | sh` does) as an ordinary sudo
# user, and checks:
#   - the installer prints no raw errors (systemctl failures, `os error`,
#     `Caused by:`) and explains the missing systemd for the detected init;
#   - the node runs under the supervisor the installer points to: the runit
#     service on Void, the OpenRC service on Alpine, the printed hand-run loop
#     on Devuan (sysvinit);
#   - the update path: a manual `freenet update`, and a crashed node that the
#     supervisor updates to the LATEST release and restarts;
#   - exit 47 (a non-Freenet program holds the client API port): the runit or
#     OpenRC service backs off without updating (below its give-up cap, where it
#     checks once for a release; the run does not reach the cap); the
#     hand-run loop checks once for a newer release (#6889) and, with the
#     latest already installed, stops;
#   - on Void and Alpine, `sudo freenet service disable --system` keeps the node off and
#     `enable` brings it back: the marker is in the service account's config
#     directory and belongs to it, not to root;
#   - on Void and Alpine, `sudo freenet service uninstall --purge` ends the running
#     node and deletes the service and the service account's data;
#   - uninstalling with the command the installer prints, which keeps the data.
#
# Inside the container runit is a runsvdir scanning /var/service (not runit as
# PID 1), OpenRC is marked by /run/openrc and driven by its real rc-service and
# supervise-daemon, Devuan by its /etc/inittab. That is
# what install.sh and `freenet service install` detect on a booted host.
#
# Environment:
#   FREENET_E2E_NEW_VERSION, FREENET_E2E_OLD_VERSION  versions without `v`;
#       default: the latest release and the one before (GitHub API).
#   FREENET_E2E_INSTALL_SH  installer to test (default: scripts/install.sh).
#   FREENET_E2E_BINARY      a freenet binary built from this checkout. On Void
#       and Alpine it replaces the installed latest release before the service
#       is installed, so the service code under test writes the service. Needed
#       until a release carries runit (#6865 shipped after v0.2.179) or OpenRC
#       support. Alpine has no glibc, so it needs a static musl build.
#   FREENET_E2E_KEEP=1      keep the container for debugging.
#   GITHUB_TOKEN            optional, for the release API.
#
# Known gaps are reported as `::warning::` lines and do not fail the run:
#   - `freenet update` does not restart a runit or OpenRC node (it only knows systemd
#     and launchd), so the old version keeps running until a restart.
#
# `freenet update` makes one GitHub API request without a token. GitHub allows
# 60 an hour per address, and hosted runners share addresses. An update that
# GitHub refused for that reason is reported as a `NOT VERIFIED` warning, not as
# a broken updater, and the run goes on with the latest release put in by
# install.sh. It does not wait: GitHub's window can outlast the job.
#
# install-e2e-linux_test.sh sources this file to test how that is judged.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
E2E_USER=alice
BIN=/home/$E2E_USER/.local/bin/freenet
FAILED=0

log() { printf '\n=== %s ===\n' "$*"; }
fail() {
    printf '::error::%s\n' "$*"
    FAILED=1
}
warn_gap() { printf '::warning::%s\n' "$*"; }

UNVERIFIED=()
unverified() {
    printf '::warning::NOT VERIFIED: GitHub rate-limits this runner, so %s was not tested.\n' "$*"
    UNVERIFIED+=("$*")
}

# ---------------------------------------------------------------- host side

resolve_versions() {
    if [ -n "${FREENET_E2E_NEW_VERSION:-}" ] && [ -n "${FREENET_E2E_OLD_VERSION:-}" ]; then
        return
    fi
    auth=()
    if [ -n "${GITHUB_TOKEN:-}" ]; then
        auth=(-H "Authorization: Bearer $GITHUB_TOKEN")
    fi
    # Published, non-prerelease releases, newest first.
    tags=$(curl -fsSL --retry 3 "${auth[@]}" \
        'https://api.github.com/repos/freenet/freenet-core/releases?per_page=20' \
        | python3 -c 'import json,sys
for r in json.load(sys.stdin):
    if not r["draft"] and not r["prerelease"]:
        print(r["tag_name"].lstrip("v"))')
    FREENET_E2E_NEW_VERSION=${FREENET_E2E_NEW_VERSION:-$(printf '%s\n' "$tags" | sed -n 1p)}
    FREENET_E2E_OLD_VERSION=${FREENET_E2E_OLD_VERSION:-$(printf '%s\n' "$tags" | sed -n 2p)}
    if [ -z "$FREENET_E2E_NEW_VERSION" ] || [ -z "$FREENET_E2E_OLD_VERSION" ]; then
        echo "::error::could not resolve the latest two releases" >&2
        exit 1
    fi
}

# Package setup, run with the image's /bin/sh before bash is installed.
# shellcheck disable=SC2016  # expanded by the container shell
PREPARE='
set -eu
case "$1" in
    void)
        xbps-install -Syu xbps >/dev/null
        xbps-install -Sy runit bash curl tar gzip sudo shadow procps-ng python3 >/dev/null
        # The image has no runlevel tree, so /var/service can dangle.
        if [ -L /var/service ] && [ ! -d /var/service ]; then rm -f /var/service; fi
        # /etc/sv as runit-void ships it (0755). Left to `freenet service
        # install`, its umask makes it 0700 and the installer, run as the
        # user, cannot see the service it wrote.
        mkdir -p /run/runit /var/service /etc/sv
        chmod 0755 /etc/sv
        ;;
    alpine)
        apk add --no-cache bash curl ca-certificates sudo shadow procps python3 openssl openrc >/dev/null
        # What OpenRC leaves behind once it booted the machine.
        mkdir -p /run/openrc
        touch /run/openrc/softlevel
        ;;
    devuan)
        export DEBIAN_FRONTEND=noninteractive
        apt-get update -qq >/dev/null
        apt-get install -y -qq curl ca-certificates sudo procps python3 openssl >/dev/null
        # The image ships without sysvinit'"'"'s /etc/inittab, which a booted
        # Devuan has. Copy only that file (sysvinit-core'"'"'s postinst writes it
        # from this template): installing the package signals PID 1, which
        # here is the container'"'"'s only process.
        if [ ! -f /etc/inittab ]; then
            (cd /tmp && apt-get download -qq sysvinit-core >/dev/null \
                && dpkg-deb --fsys-tarfile sysvinit-core_*.deb \
                    | tar -xO ./usr/share/sysvinit/inittab > /etc/inittab)
        fi
        [ -s /etc/inittab ]
        ;;
esac
useradd -m -s /bin/sh "$2"
# No password, but not locked: PAM refuses sudo for a locked account, and
# for one with no shadow entry (the Void image has no /etc/shadow).
usermod -p "*" "$2"
if [ ! -f /etc/shadow ]; then pwconv; fi
echo "$2 ALL=(ALL) NOPASSWD: ALL" > /etc/sudoers.d/e2e
chmod 0440 /etc/sudoers.d/e2e
'

host_main() {
    distro=$1
    case "$distro" in
        void) image=ghcr.io/void-linux/void-glibc:latest ;;
        alpine) image=alpine:3.21 ;;
        devuan) image=dyne/devuan:daedalus ;;
        *) echo "usage: $0 <void|alpine|devuan>" >&2; exit 2 ;;
    esac
    resolve_versions
    installer=${FREENET_E2E_INSTALL_SH:-$SCRIPT_DIR/install.sh}
    work=$(mktemp -d)
    cp "$0" "$work/e2e.sh"
    cp "$installer" "$work/install.sh"
    if [ -n "${FREENET_E2E_BINARY:-}" ]; then
        cp "$FREENET_E2E_BINARY" "$work/freenet-under-test"
        chmod 0755 "$work/freenet-under-test"
    fi
    chmod 0755 "$work" "$work/e2e.sh"
    chmod 0644 "$work/install.sh"
    name=freenet-install-e2e-$distro-$$
    cleanup() {
        if [ "${FREENET_E2E_KEEP:-0}" != 1 ]; then
            docker rm -f "$name" >/dev/null 2>&1 || true
        else
            echo "Kept container $name"
        fi
        rm -rf "$work"
    }
    trap cleanup EXIT
    echo "Testing install.sh on $distro ($image): old=$FREENET_E2E_OLD_VERSION new=$FREENET_E2E_NEW_VERSION"
    # supervise-daemon detaches, and stopping it waits until PID 1 has reaped
    # it, which `sleep` never does; --init runs an init that does.
    run_flags=()
    if [ "$distro" = alpine ]; then run_flags=(--init); fi
    docker run -d "${run_flags[@]}" --name "$name" -v "$work:/e2e:ro" "$image" sleep infinity >/dev/null
    docker exec "$name" sh -c "$PREPARE" prepare "$distro" "$E2E_USER"
    if [ "$distro" = void ]; then
        # runit's process supervisor, as stage 2 of runit-init starts it.
        docker exec -d "$name" sh -c 'exec runsvdir -P /var/service'
    fi
    docker exec -e FREENET_E2E_NEW_VERSION="$FREENET_E2E_NEW_VERSION" \
        -e FREENET_E2E_OLD_VERSION="$FREENET_E2E_OLD_VERSION" \
        "$name" bash /e2e/e2e.sh --inner "$distro"
}

# ---------------------------------------------------- container: the test

as_user() { sudo -u "$E2E_USER" -H env PATH=/usr/local/bin:/usr/bin:/bin "$@"; }

# The installer output must never show these: they are what users hit before
# install.sh learned about hosts without systemd (journey audit, 2026-12-19).
check_no_raw_errors() {
    label=$1
    file=$2
    if grep -nE 'Failed to run systemctl|os error [0-9]+|Caused by:|command not found|^Error:|systemctl: ' "$file"; then
        fail "$label printed a raw error (lines above)"
    fi
}

expect() {
    label=$1
    pattern=$2
    file=$3
    if ! grep -qF -- "$pattern" "$file"; then
        fail "$label: expected output containing: $pattern"
    fi
}

run_installer() {
    version=$1
    out=$2
    rc=0
    as_user env FREENET_VERSION="$version" sh < /e2e/install.sh > "$out" 2>&1 || rc=$?
    cat "$out"
    if [ "$rc" -ne 0 ]; then
        fail "install.sh exited $rc"
    fi
    check_no_raw_errors "install.sh ($version)" "$out"
    expect "install.sh ($version)" "Release manifest signature verified." "$out"
}

binary_version() {
    "$BIN" --version 2>/dev/null | sed -n 's/^Freenet version: v*\([0-9][0-9.]*\).*/\1/p' | head -n1
}

# PID of the running node (`freenet network`), or nothing.
node_pid() {
    pgrep -u "$E2E_USER" -f "$BIN network" | head -n1 || true
}

# True if the node still runs the binary now on disk. A node whose binary was
# replaced shows "(deleted)" and still runs the old one. Read as the node's
# user: Docker drops CAP_SYS_PTRACE, so root cannot read another user's exe.
node_is_current_binary() {
    pid=$1
    exe=$(as_user readlink "/proc/$pid/exe" 2>/dev/null || true)
    [ -n "$exe" ] && [ "${exe% (deleted)}" = "$exe" ]
}

wait_for() {
    secs=$1
    shift
    i=0
    while [ "$i" -lt "$secs" ]; do
        if "$@"; then
            return 0
        fi
        sleep 1
        i=$((i + 1))
    done
    return 1
}

node_running() { [ -n "$(node_pid)" ]; }
node_gone() { [ -z "$(node_pid)" ]; }
restarted_node_running() {
    pid=$(node_pid)
    [ -n "$pid" ] && [ "$pid" != "$1" ] && node_is_current_binary "$pid"
}
new_node_running() {
    pid=$(node_pid)
    [ -n "$pid" ] && [ "$pid" != "$1" ] && node_is_current_binary "$pid" \
        && [ "$(binary_version)" = "$FREENET_E2E_NEW_VERSION" ]
}

check_installed_version() {
    got=$(binary_version)
    if [ "$got" != "$1" ]; then
        fail "installed freenet reports version '$got', expected $1"
    fi
}

# A non-Freenet program on the client API port (7509), so the node exits 47.
# Bound to :: (dual stack): the node's primary client API address is [::1]
# when the host has IPv6 loopback, and a conflict on only the IPv4 companion
# is not fatal (server::serve_dual_stack).
start_port_holder() {
    python3 -m http.server 7509 --bind :: >/dev/null 2>&1 &
    HOLDER_PID=$!
    wait_for 10 sh -c 'curl -s -o /dev/null http://127.0.0.1:7509/' || fail "port holder did not start"
}

stop_port_holder() { kill "$HOLDER_PID" 2>/dev/null || true; wait "$HOLDER_PID" 2>/dev/null || true; }

diag() {
    echo "--- diagnostics"
    # shellcheck disable=SC2009  # want ppid, user and args for every match
    ps -eo pid,ppid,user,args | grep -v ' grep ' | grep -E 'freenet|runsv|sleep|python' || true
    for p in $(pgrep -f "$BIN" || true); do
        echo "pid $p exe: $(as_user readlink "/proc/$p/exe" 2>&1)"
    done
    echo "binary version: $(binary_version) (expected new: $FREENET_E2E_NEW_VERSION)"
    tail -n 30 /var/log/freenet/current /var/log/freenet/supervisor.log 2>/dev/null || true
    echo "---"
}

# What `freenet update` logs, also with --quiet, when GitHub refuses it. The
# node logs the same sentence from commands::auto_update; that one says nothing
# about the updater, so it must not match. Pinned to update.rs by
# install-e2e-linux_test.sh. The updater under test is the previous release's,
# so after a reword keep accepting the old text until that release is replaced.
UPDATE_REFUSED='commands::update: Update (check )?deferred: GitHub is rate-limiting release checks from this network address'

# True if the updater logged a refusal in file $1 after its first $2 lines.
# Not `grep -q` in the pipe: under pipefail an early close fails it.
update_refused_since() {
    tail -n "+$(($2 + 1))" "$1" 2>/dev/null | grep -E "$UPDATE_REFUSED" >/dev/null
}

# True once a crash has played out: the node runs the latest release, or GitHub
# refused the update and the node runs again. $1: PID of the crashed node.
crash_settled() {
    new_node_running "$1" \
        || { update_refused_since "$2" "$3" && restarted_node_running "$1"; }
}

# Crash the node: its supervisor $1, whose updater logs to file $2, must update
# it to the latest release and restart it. Returns 1 if the node was not
# updated, whether that is a failure or not verified.
check_crash_update() {
    local supervisor=$1 log_file=$2 crashed_pid seen
    # An earlier refusal in the log must not excuse this step.
    seen=$(wc -l 2>/dev/null < "$log_file" || echo 0)
    crashed_pid=$(node_pid)
    kill -KILL "$crashed_pid"
    if wait_for 240 crash_settled "$crashed_pid" "$log_file" "$seen"; then
        if [ "$(binary_version)" = "$FREENET_E2E_NEW_VERSION" ]; then return 0; fi
        unverified "the update by $supervisor after a crash"
        echo "--- logged since the crash:"
        tail -n "+$((seen + 1))" "$log_file"
        echo "---"
        check_installed_version "$FREENET_E2E_OLD_VERSION"
        return 1
    fi
    if update_refused_since "$log_file" "$seen"; then
        fail "after a crash, $supervisor did not restart the node (GitHub refused the update, which must not stop the restart)"
    else
        fail "after a crash, $supervisor did not update to $FREENET_E2E_NEW_VERSION and restart the node"
    fi
    diag
    return 1
}

# A manual `freenet update` of the old release under init system $1, whose
# service $2 (svc or openrc_svc) controls. Leaves the latest release running.
check_manual_update() {
    local init=$1 service=$2 old_pid up_out=/tmp/update.log rc=0
    old_pid=$(node_pid)
    as_user "$BIN" update > "$up_out" 2>&1 || rc=$?
    cat "$up_out"
    check_no_raw_errors "freenet update" "$up_out"
    if [ "$rc" -eq 2 ] && update_refused_since "$up_out" 0; then
        unverified "a manual 'freenet update' under $init"
        check_installed_version "$FREENET_E2E_OLD_VERSION"
        run_latest_release "$service"
        return
    fi
    [ "$rc" -eq 0 ] || fail "freenet update exited $rc"
    check_installed_version "$FREENET_E2E_NEW_VERSION"
    if ! wait_for 30 new_node_running "$old_pid"; then
        warn_gap "Known gap: 'freenet update' did not restart the $init service, so the node still runs $FREENET_E2E_OLD_VERSION until 'sudo freenet service restart'."
        "$service" restart || fail "service restart failed"
        wait_for 60 new_node_running "$old_pid" || fail "node did not run $FREENET_E2E_NEW_VERSION after a service restart"
    fi
}

# Stand-ins for an update that did not happen: later steps need the latest
# release, because an older node exits 42 for its update first.
install_latest_release() {
    local version out rc  # run_installer sets them; callers use their own
    run_installer "$FREENET_E2E_NEW_VERSION" /tmp/install-latest.log
    check_installed_version "$FREENET_E2E_NEW_VERSION"
}
run_latest_release() {
    local service=$1 old_pid
    old_pid=$(node_pid)
    install_latest_release
    "$service" restart || fail "service restart failed"
    if ! wait_for 60 new_node_running "$old_pid"; then
        fail "node did not run $FREENET_E2E_NEW_VERSION after install.sh and a service restart"
        diag
    fi
}

# The full binary path as install.sh prints it after `sudo`.
printed_sudo_line() {
    grep -E "^  sudo .*/freenet $1\$" "$2" | head -n1 | sed 's/^  //'
}

# True if the installed binary has runit service support (#6865). Releases up
# to v0.2.179 do not: their `freenet service` commands only know systemd.
supports_runit() { grep -qaF 'Freenet runit service installed' "$BIN"; }

# `freenet service <action>` when the installed binary knows runit, else
# runit's own `sv`, so older releases can still be driven by the service.
svc() {
    if supports_runit; then
        as_user sudo "$BIN" service "$1"
    else
        echo "(freenet $(binary_version) predates runit support; running: sv $1)"
        # sv waits 7s by default; ./finish backs off 10s after a restart
        # shortly after a start (runit.rs).
        sv -w 60 "$1" /var/service/freenet
    fi
}

# Re-install the old release over the running service and restart it with the
# command install.sh prints, so the service runs the old version.
runit_downgrade() {
    out=$1
    run_installer "$FREENET_E2E_OLD_VERSION" "$out"
    if [ "$(binary_version)" != "$FREENET_E2E_OLD_VERSION" ]; then
        fail "re-install did not put $FREENET_E2E_OLD_VERSION on disk (found $(binary_version))"
        return 1
    fi
    expect "re-install message" "The Freenet runit service is installed. To run the new version now:" "$out"
    restart_cmd=$(printed_sudo_line "service restart" "$out")
    if [ -z "$restart_cmd" ]; then
        fail "install.sh did not print the runit restart command"
        return 1
    fi
    old_pid=$(node_pid)
    if supports_runit; then
        as_user sh -c "$restart_cmd" || fail "'$restart_cmd' failed"
    else
        svc restart || fail "sv restart failed"
    fi
    if ! wait_for 60 restarted_node_running "$old_pid"; then
        fail "'$restart_cmd' did not restart the node on the re-installed binary"
        diag
        return 1
    fi
}

# The binary whose `service disable --system` is tested, or nothing if it still
# writes the marker to root's config directory (releases up to v0.2.180).
marker_cli() {
    for cli in /e2e/freenet-under-test "$BIN"; do
        if [ -f "$cli" ]; then
            if grep -qaF 'marker was absent' "$cli"; then echo "$cli"; fi
            return
        fi
    done
}

client_api_up() { curl -s -o /dev/null http://127.0.0.1:7509/; }

# The node process is there and its own log says it is disabled, which tells a
# parked node from one that has not opened its port yet. Nothing else in the
# container disables a node, so any such line is from this test.
node_parked() {
    node_running && ! client_api_up \
        && grep -rqF 'daemon is DISABLED' "/home/$E2E_USER/.local/state/freenet"
}

# Needs a release node running under runit: a debug build has another default
# config directory. The command itself may be a debug build.
test_disable_system() {
    cli=$(marker_cli)
    if [ -z "$cli" ]; then
        echo "(freenet $(binary_version) writes the marker for root; skipping)"
        return
    fi
    marker=/home/$E2E_USER/.config/freenet/daemon-disabled
    dis_out=/tmp/disable.log
    wait_for 120 client_api_up || fail "node did not open its client API port before the disable test"
    rc=0
    as_user sudo "$cli" service disable --system > "$dis_out" 2>&1 || rc=$?
    cat "$dis_out"
    [ "$rc" -eq 0 ] || fail "service disable --system exited $rc"
    expect "service disable" "Marker: $marker" "$dis_out"
    owner=$(stat -c %U "$marker" 2>/dev/null || echo missing)
    [ "$owner" = "$E2E_USER" ] || fail "marker $marker: owner is '$owner', expected $E2E_USER"
    if [ -e /root/.config/freenet/daemon-disabled ]; then
        fail "service disable --system wrote a marker for root"
    fi
    if ! wait_for 60 node_parked; then
        fail "the node is not parked after service disable --system"
        diag
    fi
    as_user "$cli" service status > "$dis_out" 2>&1 || true
    expect "service status" "DISABLED" "$dis_out"

    rc=0
    as_user sudo "$cli" service enable --system > "$dis_out" 2>&1 || rc=$?
    cat "$dis_out"
    [ "$rc" -eq 0 ] || fail "service enable --system exited $rc"
    [ ! -e "$marker" ] || fail "service enable --system left $marker"
    if ! wait_for 120 client_api_up; then
        fail "the node did not come back after service enable --system"
        diag
    fi
}

# `service uninstall --purge` on a running service, then the service again for
# the steps that follow. $1: supports_runit or supports_openrc. $2: the install
# command install.sh printed. The rest: the service's files. A release without
# support for this init system is replaced by the binary under test, as it could
# not install the service again.
test_service_purge() {
    supported=$1
    install_again=$2
    shift 2
    cli=$BIN
    if [ -f /e2e/freenet-under-test ]; then cli=/e2e/freenet-under-test; fi
    if ! "$supported" && [ "$cli" = "$BIN" ]; then
        echo "(freenet $(binary_version) has no support for this service; skipping)"
        return
    fi
    data_dirs="/home/$E2E_USER/.local/share/freenet /home/$E2E_USER/.config/freenet /home/$E2E_USER/.local/state/freenet"
    wait_for 120 client_api_up || fail "node did not open its client API port before the purge test"
    for p in "$@" $data_dirs; do
        [ -e "$p" ] || fail "$p is missing before the purge, so the purge test proves nothing"
    done
    # sudo must not make the command purge root's directories (#6852).
    mkdir -p /root/.local/share/freenet
    touch /root/.local/share/freenet/e2e
    purge_out=/tmp/purge.log
    rc=0
    as_user sudo "$cli" service uninstall --purge > "$purge_out" 2>&1 || rc=$?
    cat "$purge_out"
    [ "$rc" -eq 0 ] || fail "service uninstall --purge exited $rc"
    check_no_raw_errors "service uninstall --purge" "$purge_out"
    node_gone || fail "service uninstall --purge reported success and left the node running"
    [ -e /root/.local/share/freenet/e2e ] || fail "service uninstall --purge deleted root's directories"
    for p in "$@" $data_dirs "/home/$E2E_USER/.cache/freenet"; do
        if [ -e "$p" ] || [ -L "$p" ]; then
            fail "service uninstall --purge left $p behind"
        fi
    done
    sleep 5
    node_gone || fail "the node came back after service uninstall --purge"
    if ! "$supported"; then
        echo "(freenet $(binary_version) has no support for this service; installing the binary under test)"
        rm -f "$BIN"
        install -m 0755 -o "$E2E_USER" "$cli" "$BIN"
    fi
    as_user sh -c "$install_again" || fail "'$install_again' failed after a purge"
    wait_for 120 client_api_up || fail "the node did not start after a purge and a new install"
}

test_runit() {
    # The latest release, as `curl ... | sh` installs it: the runit service
    # needs a binary with runit support (#6865), which older releases lack.
    out=/tmp/install-new.log
    log "Void: install $FREENET_E2E_NEW_VERSION with install.sh"
    run_installer "$FREENET_E2E_NEW_VERSION" "$out"
    check_installed_version "$FREENET_E2E_NEW_VERSION"
    expect "no-systemd message" "This system uses runit, not systemd" "$out"
    if [ -f /e2e/freenet-under-test ]; then
        log "Void: replace the installed release with the freenet binary under test"
        install -m 0755 -o "$E2E_USER" /e2e/freenet-under-test "$BIN"
        "$BIN" --version
    fi
    install_cmd=$(printed_sudo_line "service install --system" "$out")
    if [ -z "$install_cmd" ]; then
        fail "install.sh did not print the runit service install command"
        return
    fi

    log "Void: run the printed command: $install_cmd"
    svc_out=/tmp/service-install.log
    rc=0
    as_user sh -c "$install_cmd" > "$svc_out" 2>&1 || rc=$?
    cat "$svc_out"
    [ "$rc" -eq 0 ] || fail "'$install_cmd' exited $rc"
    check_no_raw_errors "service install" "$svc_out"
    expect "service install" "runit started the service" "$svc_out"
    if ! wait_for 60 node_running; then
        fail "runit did not start the node"
        sv status /var/service/freenet || true
        diag
        return
    fi
    sv status /var/service/freenet

    log "Void: re-install $FREENET_E2E_OLD_VERSION, then a manual 'freenet update'"
    out2=/tmp/install-old.log
    runit_downgrade "$out2" || return
    check_manual_update runit svc

    log "Void: 'service disable --system' keeps the node off, 'enable' brings it back"
    test_disable_system

    log "Void: re-install $FREENET_E2E_OLD_VERSION over the running service"
    runit_downgrade /tmp/install-old-again.log || return

    log "Void: crash the node; runit's finish script must update it and restart"
    check_crash_update runit /var/log/freenet/current || run_latest_release svc

    # With the latest release installed: an older node exits 42 for its
    # update before it ever checks the port.
    log "Void: exit 47 (port held by another program) must not run the updater below the give-up cap"
    svc stop || fail "service stop failed"
    wait_for 60 node_gone || fail "node still running after service stop"
    # Only lines logged from here on count.
    log_lines=$(wc -l < /var/log/freenet/current 2>/dev/null || echo 0)
    new_log() { tail -n "+$((log_lines + 1))" /var/log/freenet/current 2>/dev/null; }
    start_port_holder
    # `sv up` does not wait: the node exits 47 at once, so a start command
    # that waits for it to be running would report a failure.
    sv up /var/service/freenet || fail "sv up failed"
    if ! wait_for 90 sh -c "tail -n +$((log_lines + 1)) /var/log/freenet/current | grep -q 'the client API port is used by another program'"; then
        fail "runit finish did not report the port held by another program (exit 47)"
        diag
    fi
    # Any of ./finish's updater outcomes (runit.rs) means it ran the updater.
    if new_log | grep -E 'update exit|updated or rolled back|nothing to update|update after exit'; then
        fail "exit 47 under runit ran the updater (lines above)"
    fi
    svc stop || true
    stop_port_holder

    log "Void: 'service uninstall --purge'"
    svc start || fail "service start after the port was freed failed"
    test_service_purge supports_runit "$install_cmd" /etc/sv/freenet /var/service/freenet

    log "Void: uninstall with the printed command"
    if ! supports_runit && [ -f /e2e/freenet-under-test ]; then
        echo "(freenet $(binary_version) predates runit support; uninstalling with the binary under test)"
        install -m 0755 -o "$E2E_USER" /e2e/freenet-under-test "$BIN"
    fi
    uninstall_cmd=$(printed_sudo_line uninstall "$out2")
    if [ -z "$uninstall_cmd" ]; then
        fail "install.sh did not print 'sudo ... uninstall' for the runit service"
        uninstall_cmd="sudo $BIN uninstall"
    fi
    un_out=/tmp/uninstall.log
    rc=0
    as_user sh -c "$uninstall_cmd" > "$un_out" 2>&1 || rc=$?
    cat "$un_out"
    [ "$rc" -eq 0 ] || fail "'$uninstall_cmd' exited $rc"
    check_no_raw_errors "uninstall" "$un_out"
    wait_for 30 node_gone || fail "node still running after uninstall"
    for p in /etc/sv/freenet /var/service/freenet "$BIN"; do
        if [ -e "$p" ] || [ -L "$p" ]; then
            fail "uninstall left $p behind"
        fi
    done
    [ -d "/home/$E2E_USER/.local/share/freenet" ] || fail "uninstall without --purge deleted the data"
}

# True if the installed binary has OpenRC service support (#5125).
supports_openrc() { grep -qaF 'Freenet OpenRC service installed' "$BIN"; }

# `freenet service <action>` when the installed binary knows OpenRC, else
# OpenRC's own rc-service, so older releases can still be driven by the service.
openrc_svc() {
    if supports_openrc; then
        as_user sudo "$BIN" service "$1"
    else
        echo "(freenet $(binary_version) predates OpenRC support; running: rc-service freenet $1)"
        rc-service freenet "$1"
    fi
}

# Re-install the old release over the running service and restart it.
openrc_downgrade() {
    out=$1
    run_installer "$FREENET_E2E_OLD_VERSION" "$out"
    check_installed_version "$FREENET_E2E_OLD_VERSION"
    expect "re-install message" "The Freenet OpenRC service is installed. To run the new version now:" "$out"
    if [ -z "$(printed_sudo_line "service restart" "$out")" ]; then
        fail "install.sh did not print the OpenRC restart command"
    fi
    old_pid=$(node_pid)
    openrc_svc restart || fail "service restart failed"
    if ! wait_for 60 restarted_node_running "$old_pid"; then
        fail "a service restart did not run the re-installed binary"
        diag
        return 1
    fi
}

openrc_stopped() { ! rc-service freenet status >/dev/null 2>&1; }

test_openrc() {
    sup_log=/var/log/freenet/supervisor.log
    out=/tmp/install-new.log
    log "Alpine: install $FREENET_E2E_NEW_VERSION with install.sh"
    run_installer "$FREENET_E2E_NEW_VERSION" "$out"
    check_installed_version "$FREENET_E2E_NEW_VERSION"
    expect "no-systemd message" "This system uses OpenRC, not systemd" "$out"
    if [ -f /e2e/freenet-under-test ]; then
        log "Alpine: replace the installed release with the freenet binary under test"
        install -m 0755 -o "$E2E_USER" /e2e/freenet-under-test "$BIN"
        "$BIN" --version
    fi
    install_cmd=$(printed_sudo_line "service install --system" "$out")
    if [ -z "$install_cmd" ]; then
        fail "install.sh did not print the OpenRC service install command"
        return
    fi

    log "Alpine: run the printed command: $install_cmd"
    svc_out=/tmp/service-install.log
    rc=0
    as_user sh -c "$install_cmd" > "$svc_out" 2>&1 || rc=$?
    cat "$svc_out"
    [ "$rc" -eq 0 ] || fail "'$install_cmd' exited $rc"
    check_no_raw_errors "service install" "$svc_out"
    expect "service install" "OpenRC started the service" "$svc_out"
    # node_pid only matches processes of the unprivileged user.
    if ! wait_for 60 node_running; then
        fail "OpenRC did not start the node as $E2E_USER"
        rc-service freenet status || true
        diag
        return
    fi
    rc-service freenet status || fail "rc-service does not report the service as started"
    # Captured, not piped to grep -q: an early close fails under pipefail.
    enabled=$(rc-update show default)
    case "$enabled" in
        *freenet*) ;;
        *) fail "the service is not enabled in the default runlevel" ;;
    esac

    log "Alpine: re-install $FREENET_E2E_OLD_VERSION, then a manual 'freenet update'"
    out2=/tmp/install-old.log
    openrc_downgrade "$out2" || return
    check_manual_update OpenRC openrc_svc

    log "Alpine: 'service disable --system' keeps the node off, 'enable' brings it back"
    test_disable_system

    log "Alpine: re-install $FREENET_E2E_OLD_VERSION over the running service"
    openrc_downgrade /tmp/install-old-again.log || return

    log "Alpine: crash the node; the supervisor must update it and restart"
    check_crash_update "the supervisor" "$sup_log" || run_latest_release openrc_svc

    log "Alpine: kill the supervisor; its node must not be left behind beside a new one"
    old_pid=$(node_pid)
    pkill -KILL -u "$E2E_USER" -f '^/bin/sh /etc/freenet/openrc-supervisor' || fail "no supervisor to kill"
    if ! wait_for 90 restarted_node_running "$old_pid" || [ -e "/proc/$old_pid" ]; then
        fail "the respawned supervisor did not replace the node of the killed one"
        diag
    fi

    # With the latest release installed: an older node exits 42 for its
    # update before it ever checks the port.
    log "Alpine: exit 43 (another Freenet node runs) must stop the service, and a later start must work"
    openrc_svc stop || fail "service stop failed"
    wait_for 60 node_gone || fail "node still running after service stop"
    as_user "$BIN" network > /tmp/hand-run.log 2>&1 &
    wait_for 120 client_api_up || fail "the hand-run node did not open its client API port"
    openrc_svc start || fail "service start failed"
    if ! wait_for 60 openrc_stopped; then
        fail "the service did not stop although another node runs"
        diag
    fi
    pkill -KILL -u "$E2E_USER" -f "$BIN network" || true
    wait_for 30 node_gone || fail "could not stop the hand-run node"
    openrc_svc start || fail "service start failed"
    wait_for 60 node_running || fail "the service did not start again after standing down"

    log "Alpine: exit 47 (port held by another program) must not run the updater below the give-up cap"
    openrc_svc stop || fail "service stop failed"
    wait_for 60 node_gone || fail "node still running after service stop"
    # Only lines logged from here on count.
    log_lines=$(wc -l < "$sup_log" 2>/dev/null || echo 0)
    start_port_holder
    openrc_svc start || fail "service start failed"
    if ! wait_for 90 sh -c "tail -n +$((log_lines + 1)) $sup_log | grep -q 'the client API port is used by another program'"; then
        fail "the supervisor did not report the port held by another program (exit 47)"
        diag
    fi
    # Any of the supervisor's updater outcomes (openrc.rs) means it ran it.
    if tail -n "+$((log_lines + 1))" "$sup_log" | grep -E 'update exit|updated or rolled back|nothing to update|update after exit'; then
        fail "exit 47 under OpenRC ran the updater (lines above)"
    fi
    # This stop interrupts the supervisor's backoff.
    openrc_svc stop || fail "service stop during the exit 47 backoff failed"
    stop_port_holder
    openrc_svc start || fail "service start after the port was freed failed"
    wait_for 60 node_running || fail "the node did not start after the port was freed"

    log "Alpine: 'service uninstall --purge'"
    test_service_purge supports_openrc "$install_cmd" /etc/init.d/freenet /etc/freenet/openrc-supervisor /etc/runlevels/default/freenet

    log "Alpine: uninstall with the printed command"
    if ! supports_openrc && [ -f /e2e/freenet-under-test ]; then
        echo "(freenet $(binary_version) predates OpenRC support; uninstalling with the binary under test)"
        rm -f "$BIN"
        install -m 0755 -o "$E2E_USER" /e2e/freenet-under-test "$BIN"
    fi
    uninstall_cmd=$(printed_sudo_line uninstall "$out2")
    if [ -z "$uninstall_cmd" ]; then
        fail "install.sh did not print 'sudo ... uninstall' for the OpenRC service"
        uninstall_cmd="sudo $BIN uninstall"
    fi
    un_out=/tmp/uninstall.log
    rc=0
    as_user sh -c "$uninstall_cmd" > "$un_out" 2>&1 || rc=$?
    cat "$un_out"
    [ "$rc" -eq 0 ] || fail "'$uninstall_cmd' exited $rc"
    check_no_raw_errors "uninstall" "$un_out"
    wait_for 30 node_gone || fail "node still running after uninstall"
    for p in /etc/init.d/freenet /etc/freenet/openrc-supervisor /etc/runlevels/default/freenet "$BIN"; do
        if [ -e "$p" ] || [ -L "$p" ]; then
            fail "uninstall left $p behind"
        fi
    done
    [ -d "/home/$E2E_USER/.local/share/freenet" ] || fail "uninstall without --purge deleted the data"
}

# The loop install.sh prints for init systems it has no service for.
extract_loop() {
    sed -n '/^  while :; do$/,/^  done$/p' "$1"
}

test_hand_run_loop() {
    distro=$1
    init=$2
    out=/tmp/install-old.log
    log "$distro: install $FREENET_E2E_OLD_VERSION with install.sh"
    run_installer "$FREENET_E2E_OLD_VERSION" "$out"
    check_installed_version "$FREENET_E2E_OLD_VERSION"
    expect "no-systemd message" "This system does not use systemd (init system looks like: $init)." "$out"
    extract_loop "$out" > /tmp/loop.sh
    if ! grep -q 'network; s=' /tmp/loop.sh; then
        fail "install.sh did not print the hand-run loop"
        return
    fi
    chmod 0644 /tmp/loop.sh
    if [ -e "/home/$E2E_USER/.config/systemd/user/freenet.service" ]; then
        fail "install.sh left a systemd user unit on a host without systemd"
    fi

    log "$distro: run the printed loop; crash the node; it must update and restart"
    as_user sh -x /tmp/loop.sh > /tmp/loop1.log 2>&1 &
    loop_pid=$!
    if ! wait_for 60 node_running; then
        fail "the printed loop did not start the node"
        cat /tmp/loop1.log
        return
    fi
    updated=1
    check_crash_update "the loop" /tmp/loop1.log || updated=0
    # Stop the loop, then the node. Not by a TERM to the node: one that
    # lands before the node installs its handler, which can be well after its
    # client API answers, ends it with 143 and the loop runs the updater.
    pkill -KILL -u "$E2E_USER" -f '/tmp/loop.sh' || true
    kill "$loop_pid" 2>/dev/null || true
    pkill -KILL -u "$E2E_USER" -f "$BIN network" || true
    wait_for 30 node_gone || fail "could not stop the node started by the loop"
    cat /tmp/loop1.log

    # With the latest release installed, by the crash test or here: an older
    # node exits 42 for its update before it ever checks the port.
    if [ "$updated" -eq 0 ]; then install_latest_release; fi
    log "$distro: exit 47 (port held by another program) must check for a release once, then end the loop"
    start_port_holder
    rc=0
    as_user timeout 180 sh -x /tmp/loop.sh > /tmp/loop47.log 2>&1 || rc=$?
    stop_port_holder
    cat /tmp/loop47.log
    # A loop that breaks on 47 exits 0; timeout exits 124 when it fires.
    if [ "$rc" -ne 0 ]; then
        fail "the loop did not end by itself with the client API port held (exit $rc)"
        diag
    fi
    if ! grep -qE '^\+* *s=47$' /tmp/loop47.log; then
        fail "the node did not exit 47 with the client API port held"
    fi
    # Since #6889 the loop runs `freenet update` once on 47, without the stop
    # status (a 47 there makes the updater skip the check), and stops unless
    # it installed a release. The latest is installed, so: one update, no
    # stop status in it, and no second start of the node.
    # grep -c, not `grep -q` in a pipe: under pipefail an early close fails it.
    updates=$(grep -cE '^\+.*update --quiet' /tmp/loop47.log || true)
    if [ "$updates" -ne 1 ]; then
        fail "exit 47 ran 'freenet update' $updates times in the loop, expected once"
    fi
    if grep -qE '^\+.*FREENET_POST_STOP_EXIT_CODE=[^ ]' /tmp/loop47.log; then
        fail "the update after exit 47 got a stop status, so it skipped the release check"
    fi
    starts=$(grep -cE '^\+.* network$' /tmp/loop47.log || true)
    if [ "$starts" -ne 1 ]; then
        fail "with nothing newer to install, the loop started the node $starts times after exit 47, expected once"
    fi

    log "$distro: uninstall with the printed command"
    un_out=/tmp/uninstall.log
    rc=0
    as_user "$BIN" uninstall > "$un_out" 2>&1 || rc=$?
    cat "$un_out"
    expect "uninstall hint" "  $BIN uninstall" "$out"
    [ "$rc" -eq 0 ] || fail "freenet uninstall exited $rc"
    check_no_raw_errors "uninstall" "$un_out"
    [ ! -e "$BIN" ] || fail "uninstall left $BIN behind"
}

inner_main() {
    distro=$1
    case "$distro" in
        # A step that cannot go on returns non-zero after recording why. Called
        # from `||`, so `set -e` is off inside: steps check their own results.
        void) test_runit || true ;;
        alpine) test_openrc || true ;;
        devuan) test_hand_run_loop devuan sysvinit || true ;;
    esac
    if [ "${#UNVERIFIED[@]}" -ne 0 ]; then
        echo "NOT VERIFIED on $distro, because GitHub rate-limits this runner:"
        printf '  - %s\n' "${UNVERIFIED[@]}"
    fi
    if [ "$FAILED" -ne 0 ]; then
        echo "FAILED: install.sh end-to-end on $distro"
        exit 1
    fi
    if [ "${#UNVERIFIED[@]}" -ne 0 ]; then
        echo "PASSED except for the steps NOT VERIFIED above: install.sh end-to-end on $distro"
    else
        echo "PASSED: install.sh end-to-end on $distro"
    fi
}

# Not when sourced by the test.
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
    case "${1:-}" in
        --inner) inner_main "$2" ;;
        *) host_main "${1:-}" ;;
    esac
fi
