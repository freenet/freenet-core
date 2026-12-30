#!/bin/sh
# Freenet uninstaller script
# Usage: curl -fsSL https://freenet.org/uninstall.sh | sh
#
# Removes Freenet from the current user's install:
#  - Stops and removes the user systemd service / launchd agent, and on macOS
#    stops Freenet.app.
#  - Deletes the freenet and fdev binaries from every known install
#    location (install.sh default ~/.local/bin, cargo install default
#    ~/.cargo/bin, and FREENET_INSTALL_DIR if set), and on macOS the links
#    Freenet.app put in /usr/local/bin.
#  - Optionally purges data, config, cache, and logs.
#
# This script works even when the installed `freenet` binary is missing,
# broken, or invoked from the wrong user account. For a one-stop shop,
# `freenet uninstall` is still the preferred path when the binary runs;
# this script exists for the cases where it doesn't (a stale install, a
# user who tried `sudo freenet uninstall` and had it silently no-op
# because ~/.local/bin wasn't on sudo's PATH, etc.).
#
# Options (via environment variables or flags):
#   --purge                Also delete data, config, cache, and logs
#   --keep-data            Keep data, config, cache, and logs (skip prompt)
#   -y, --yes              Non-interactive: assume "keep data" when neither
#                          --purge nor --keep-data is set
#   FREENET_PURGE=1        Same as --purge
#   FREENET_KEEP_DATA=1    Same as --keep-data

set -eu

# Colors for output (if terminal supports it)
if [ -t 1 ]; then
    RED='\033[0;31m'
    GREEN='\033[0;32m'
    YELLOW='\033[1;33m'
    BLUE='\033[0;34m'
    NC='\033[0m' # No Color
else
    RED=''
    GREEN=''
    YELLOW=''
    BLUE=''
    NC=''
fi

info() {
    printf "${BLUE}info:${NC} %s\n" "$1"
}

success() {
    printf "${GREEN}success:${NC} %s\n" "$1"
}

warn() {
    printf "${YELLOW}warning:${NC} %s\n" "$1"
}

error() {
    printf "${RED}error:${NC} %s\n" "$1" >&2
    exit 1
}

has_cmd() {
    command -v "$1" >/dev/null 2>&1
}

# System-wide service paths that `freenet service install --system` writes on
# systemd, runit (Void/Debian /etc/sv, Artix /etc/runit/sv), and OpenRC.
SYSTEM_UNIT=/etc/systemd/system/freenet.service
RUNIT_SV_DIR=/etc/sv/freenet
RUNIT_ARTIX_SV_DIR=/etc/runit/sv/freenet
OPENRC_INIT=/etc/init.d/freenet
OPENRC_SUPERVISOR=/etc/freenet/openrc-supervisor

# True if Freenet's OpenRC system service files exist (ignoring a foreign
# /etc/init.d/freenet without Freenet's managed-file marker).
has_openrc_system_service() {
    [ -f "$OPENRC_SUPERVISOR" ] ||
        { [ -f "$OPENRC_INIT" ] &&
            grep -q '^# Managed by freenet service install$' "$OPENRC_INIT" 2>/dev/null; }
}

# True if `freenet service install` wrote the runit service in $1.
is_our_runit_service() {
    # shellcheck disable=SC2016  # literal text, not an expansion
    [ -f "$1/run" ] && grep -q '^# `freenet service install --system`;' "$1/run" 2>/dev/null
}

# Print the start of a command that runs the freenet binary under sudo:
# `sudo <absolute path>`. A bare `sudo freenet` fails with "command not
# found", because sudo's secure_path does not include ~/.local/bin, where
# install.sh puts the binary. Prefer the binary the installed system service
# runs (systemd unit, OpenRC supervisor, or runit run script), then an
# absolute `freenet` on PATH, else the bare name.
sudo_freenet_cmd() {
    fn_bin=""
    if [ -r "$SYSTEM_UNIT" ]; then
        fn_bin=$(sed -n 's/^ExecStart=\([^[:space:]]*\).*/\1/p' "$SYSTEM_UNIT" | head -n 1)
    fi
    case "$fn_bin" in
        /*) ;;
        *)
            if [ -r "$OPENRC_SUPERVISOR" ]; then
                fn_bin=$(sed -n "s/^BINARY='\(.*\)'$/\1/p" "$OPENRC_SUPERVISOR" | head -n 1 | sed "s/'\\\\''/'/g")
            fi
            ;;
    esac
    case "$fn_bin" in
        /*) ;;
        *)
            for fn_runit_dir in "$RUNIT_SV_DIR" "$RUNIT_ARTIX_SV_DIR"; do
                if [ -r "$fn_runit_dir/run" ]; then
                    fn_bin=$(sed -n "s/.*FREENET_SYSTEMD_FAST_CRASH=1 '\(.*\)' network$/\1/p" "$fn_runit_dir/run" | head -n 1 | sed "s/'\\\\''/'/g")
                    case "$fn_bin" in /*) break ;; esac
                fi
            done
            ;;
    esac
    case "$fn_bin" in
        /*) ;;
        *) fn_bin=$(command -v freenet 2>/dev/null || true) ;;
    esac
    case "$fn_bin" in
        /*) ;;
        *) fn_bin=freenet ;;
    esac
    # Quote the path when a shell would split or expand it.
    case "$fn_bin" in
        *[!A-Za-z0-9_./+-]*)
            printf "sudo '%s'\n" "$(printf '%s' "$fn_bin" | sed "s/'/'\\\\''/g")"
            ;;
        *)
            printf 'sudo %s\n' "$fn_bin"
            ;;
    esac
}

# Warn that a system-wide service exists and say how to remove it natively.
# Never invoke the freenet binary here: Step 2 below deletes ~/.local/bin/freenet,
# so `sudo <that path> service uninstall --system` would fail with "command not
# found" once this script ends.
warn_system_unit() {
    warn "A system-wide service unit exists at ${SYSTEM_UNIT}.
       This script only manages the user-level install. Remove the system unit with:
         sudo systemctl disable --now freenet && sudo rm ${SYSTEM_UNIT} && sudo systemctl daemon-reload"
}

warn_runit_service() {
    warn "A system-wide runit service exists at $1.
       This script only manages the user-level install. Remove the runit service with:
         sudo sv down $1; sudo rm -f /var/service/freenet /run/runit/service/freenet /etc/service/freenet /service/freenet && sleep 6 && sudo rm -rf $1"
}

warn_openrc_service() {
    # Alpine ships doas, not sudo.
    if ! has_cmd sudo && has_cmd doas; then as_root=doas; else as_root=sudo; fi
    warn "A system-wide OpenRC service exists at ${OPENRC_INIT}.
       This script only manages the user-level install. Remove the OpenRC service with:
         ${as_root} rc-service freenet stop; ${as_root} rc-update del freenet default; ${as_root} rm -f ${OPENRC_INIT} ${OPENRC_SUPERVISOR}"
}

# Where each logged-in user's systemd keeps its files.
RUN_USER_DIR=/run/user

# Root's home directory.
ROOT_HOME=~root

# If root runs this with another user's HOME (su -m, a sudo that keeps it), print
# the IDs of the users other than root who own it or the service unit $1 in it.
other_users() {
    if [ "$(id -u)" -ne 0 ] || [ "${HOME%/}" = "$ROOT_HOME" ]; then return 0; fi
    for ou_uid in $(stat -c %u "${HOME}/." 2>/dev/null) $(stat -c %u "$1" 2>/dev/null); do
        if [ "$ou_uid" -ne 0 ]; then echo "$ou_uid"; fi
    done
}

# True if the systemd of the user with ID $1 may be running. Without it their
# service does not run either. A directory we may not look into counts as running.
user_systemd_may_run() {
    [ -e "${RUN_USER_DIR}/$1/systemd" ] ||
        { [ -d "${RUN_USER_DIR}/$1" ] && [ ! -x "${RUN_USER_DIR}/$1" ]; }
}

# Stop and remove the user's systemd service. Exits, with nothing removed, if
# the service may still be running: Freenet's files must not be deleted under it.
stop_user_service() {
    UNIT="${HOME}/.config/systemd/user/freenet.service"
    others=$(other_users "$UNIT")
    if [ -n "$others" ]; then
        # `systemctl --user` would reach root's own service instead.
        [ -f "$UNIT" ] || return 0
        for other in $others; do
            if user_systemd_may_run "$other"; then
                error "HOME is ${HOME}, and the Freenet service there belongs to the user with ID ${other}.
       Root cannot stop it from here. Nothing was removed.
       Run this again as that user, without sudo."
            fi
        done
        rm -f "$UNIT"
        removed_service="user systemd"
        info "Removed ${UNIT}"
        return 0
    fi
    # The unit file may exist even if the service never ran.
    if [ ! -f "$UNIT" ] &&
        ! { has_cmd systemctl && systemctl --user status freenet.service >/dev/null 2>&1; }; then
        return 0
    fi
    info "Stopping user systemd service..."
    unit_uid=$(id -u)
    # This also succeeds for a service that is not running.
    stop_status=0
    stop_output=$(systemctl --user stop freenet.service 2>&1) || stop_status=$?
    # Status 5: systemd answered that it has no such service loaded, for example
    # because the unit file is broken or not where it looks.
    if [ "$stop_status" -ne 0 ] && [ "$stop_status" -ne 5 ] && user_systemd_may_run "$unit_uid"; then
        error "Could not stop the Freenet service, so nothing was removed.
       ${stop_output}
       If systemctl could not connect to the bus (as after su or in cron), log in
       as the user with ID ${unit_uid}, for example over SSH, and run this again. Or, as
       that user, first run:
         export XDG_RUNTIME_DIR=/run/user/${unit_uid}"
    fi
    systemctl --user disable freenet.service >/dev/null 2>&1 || true
    removed_service="user systemd"
    if [ -f "$UNIT" ]; then
        rm -f "$UNIT"
        info "Removed ${UNIT}"
    fi
}

# --- Linux helpers ---------------------------------------------------------

# Print a line for each process that has the file $1 open, as far as this user
# may see.
linux_name_users() {
    ln_named=""
    for ln_fd in /proc/[0-9]*/fd/*; do
        ln_pid=${ln_fd#/proc/}
        ln_pid=${ln_pid%%/*}
        [ "$ln_pid" != "$ln_named" ] || continue
        # shellcheck disable=SC3013 # dash, BusyBox and bash all have -ef
        [ "$ln_fd" -ef "$1" ] || continue
        ln_named=$ln_pid
        ln_command=$(tr '\0' ' ' 2>/dev/null <"/proc/${ln_pid}/cmdline") || ln_command=""
        printf '  pid %s: %s\n' "$ln_pid" "${ln_command% }"
    done
}

# Fail if a node still has its database open after a few seconds: it holds a lock
# on the file while it runs. Without `flock` (util-linux, BusyBox) this cannot tell.
linux_ensure_stopped() {
    command -v flock >/dev/null 2>&1 || return 0
    le_wait=5
    # A network node's database, and that of `freenet local`.
    for le_db in "${HOME}/.local/share/freenet/db/db" "${HOME}/.local/share/freenet/db/local/db"; do
        [ -e "$le_db" ] || continue
        [ -r "$le_db" ] ||
            error "The data was not removed. Could not check whether a node is using ${le_db}.
If one is, stop it. Then run this again with --purge, as a user who may read that file."
        while :; do
            le_status=0
            le_error=$(flock -s -n "$le_db" true 2>&1) || le_status=$?
            # 1 is "locked", unless flock itself prints an error: BusyBox does that and
            # exits 1 on a file system without locks.
            [ "$le_status" -eq 1 ] || break
            case "$le_error" in *"flock: "*) break ;; esac
            if [ "$le_wait" -le 0 ]; then
                le_users=$(linux_name_users "$le_db")
                if [ -n "$le_users" ]; then
                    le_users=":
${le_users}"
                fi
                error "The data was not removed. A running Freenet node is using ${HOME}/.local/share/freenet${le_users:-.}
Stop it, then run this again with --purge."
            fi
            sleep 1
            le_wait=$((le_wait - 1))
        done
    done
}

# --- macOS helpers ---------------------------------------------------------
#
# Freenet.app opened from Finder is not a launchd job of ours, so unloading the
# agents does not stop it. A process is Freenet's if its executable is, whatever
# its arguments. This stops only the agents and the app, and refuses to go on if
# anything else is left.

# install.sh's and `freenet service install`'s agent, and Freenet.app's Launch
# at Login.
MAC_AGENTS="org.freenet.node org.freenet.Freenet"

# Print "<kind> <pid>" for each Freenet process of the user ids in $1: "app" for
# Freenet.app as macOS starts it, "updater" for the script that replaces the app
# and reopens it, "other" for the rest.
mac_look() {
    # Two listings, because `ps` does not mark where a path with spaces ends and
    # the arguments begin.
    ml_exes=$(ps -A -ww -o uid= -o pid= -o ppid= -o stat= -o comm= 2>/dev/null) || ml_exes=""
    ml_commands=$(ps -A -ww -o pid= -o command= 2>/dev/null) || ml_commands=""
    if [ -z "$ml_exes" ] || [ -z "$ml_commands" ]; then
        error "Could not list processes, so cannot tell whether Freenet is running."
    fi
    printf '%s\n' "$ml_commands" "= executables =" "$ml_exes" | LC_ALL=C awk -v users=" $1 " '
        $0 == "= executables =" { listed = 1; next }
        !listed {
            pid = $1
            sub(/^[ \t]*[^ \t]+[ \t]+/, "")
            sub(/[ \t]+$/, "")
            command[pid] = $0
            next
        }
        index(users, " " $1 " ") && $4 !~ /^Z/ { # Z: it has exited
            pid = $2
            parent = $3
            sub(/^[ \t]*[^ \t]+[ \t]+[^ \t]+[ \t]+[^ \t]+[ \t]+[^ \t]+[ \t]+/, "")
            sub(/[ \t]+$/, "")
            exe = $0
            name = exe
            sub(/.*\//, "", name)
            if (name == "bash" && index(command[pid], "/macos-bundle-updater.sh ")) {
                print "updater", pid
            } else if (name == "freenet" || name == "freenet-bin") {
                kind = "other"
                if (parent == 1 && exe ~ /\.app\/Contents\/MacOS\/freenet-bin$/ &&
                    (command[pid] == exe || command[pid] == (exe " service run-wrapper")))
                    kind = "app"
                print kind, pid
            }
        }'
}

# Wait up to $1 seconds until no process of kind $2 ("any" for all) of the user
# ids in $3 is left. Prints the pids of those that are.
mac_wait() {
    mw_wait=$1
    while :; do
        mw_now=$(mac_look "$3") || exit 1
        mw_pids=$(printf '%s\n' "$mw_now" | awk -v kind="$2" '
            NF && (kind == "any" || $1 == kind) { printf "%s%s", space, $2; space = " " }')
        if [ -z "$mw_pids" ] || [ "$mw_wait" -le 0 ]; then break; fi
        sleep 1
        mw_wait=$((mw_wait - 1))
    done
    printf '%s' "$mw_pids"
}

# Fail if an update of the app is running: it reopens the app when it is done,
# and stopping it halfway could leave no app installed. $1 is as in mac_look.
mac_refuse_update() {
    mu_pids=$(mac_wait 0 updater "$1") || exit 1
    [ -z "$mu_pids" ] ||
        error "An update of Freenet.app is being installed. Try again in a minute."
}

# Fail if a Freenet process is left after the few seconds that a command such as
# `freenet open` needs. $1 is as in mac_look, $2 what was not done.
mac_ensure_stopped() {
    me_pids=$(mac_wait 5 any "$1") || exit 1
    mac_refuse_update "$1"
    [ -z "$me_pids" ] || error "Freenet is still running (pid ${me_pids}). $2
Stop it with \`kill ${me_pids}\` (or \`sudo kill\` if root started it), then run this again."
}

# Print the launchd targets where agent $1 is loaded: the user's GUI session, or
# outside it, as when it was loaded over SSH.
mac_agent_targets() {
    for ma_domain in gui user; do
        ma_target="${ma_domain}/$(id -u)/$1"
        if launchctl print "$ma_target" >/dev/null 2>&1; then echo "$ma_target"; fi
    done
}

# Unload both agents, stop Freenet.app, and remove the agents' plists. Sets
# removed_service if there was anything. Fails, and removes nothing, if Freenet
# is still running afterwards.
stop_mac_freenet() {
    sm_uid=$(id -u)
    mac_refuse_update "$sm_uid"
    # bootout can return while the node is still shutting down.
    sm_wait=30
    for sm_label in $MAC_AGENTS; do
        for sm_target in $(mac_agent_targets "$sm_label"); do
            info "Stopping the launchd agent ${sm_label}..."
            launchctl bootout "$sm_target" >/dev/null 2>&1 || true
            removed_service="launchd"
        done
        while [ -n "$(mac_agent_targets "$sm_label")" ] && [ "$sm_wait" -gt 0 ]; do
            sleep 1
            sm_wait=$((sm_wait - 1))
        done
    done
    sm_apps=$(mac_wait 0 app "$sm_uid") || exit 1
    if [ -n "$sm_apps" ]; then
        info "Stopping Freenet.app..."
        # shellcheck disable=SC2086  # one argument per pid
        kill -TERM $sm_apps 2>/dev/null || true
        removed_service="Freenet.app"
        # It gives its node 12 seconds.
        mac_wait 25 app "$sm_uid" >/dev/null || exit 1
    fi
    mac_ensure_stopped "$sm_uid" "Nothing was removed."
    for sm_label in $MAC_AGENTS; do
        # Without its plist, an agent that is still loaded would be harder to
        # find and unload.
        for sm_target in $(mac_agent_targets "$sm_label"); do
            error "launchd did not unload the Freenet agent. Nothing was removed.
Run \`launchctl bootout ${sm_target}\` to see why, then run this again."
        done
    done
    for sm_label in $MAC_AGENTS; do
        sm_plist="${HOME}/Library/LaunchAgents/${sm_label}.plist"
        [ -f "$sm_plist" ] || continue
        rm -f "$sm_plist"
        info "Removed ${sm_plist}"
        removed_service="launchd"
    done
}

# True if $1 is a link Freenet.app made to its own $2. The app may be gone.
is_app_cli_link() {
    [ -L "$1" ] || return 1
    il_target=$(readlink "$1") || return 1
    case "$il_target" in
        */Contents/MacOS/"$2") ;;
        *) return 1 ;;
    esac
    il_bundle=${il_target%/Contents/MacOS/*}
    case "${il_bundle##*/}" in
        Freenet*.app) return 0 ;;
        *) return 1 ;;
    esac
}

# Remove Freenet.app's links from the directory $1. Adds the ones that need an
# administrator to links_left, quoted for a shell.
links_left=""
shell_quote() {
    printf "'%s'" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"
}
remove_cli_links() {
    for rl_pair in freenet:freenet-bin fdev:fdev; do
        rl_link="$1/${rl_pair%%:*}"
        is_app_cli_link "$rl_link" "${rl_pair#*:}" || continue
        rl_quoted=$(shell_quote "$rl_link")
        case "$links_left" in *" $rl_quoted"*) continue ;; esac
        if rm -f "$rl_link" 2>/dev/null; then
            info "Removed ${rl_link}"
            removed_binaries="1"
        else
            links_left="${links_left} ${rl_quoted}"
        fi
    done
}

# scripts/test-uninstall-sh.sh sources this file with
# FREENET_UNINSTALL_SH_LIB=1 to unit-test the helpers above; stop here
# without touching anything.
if [ "${FREENET_UNINSTALL_SH_LIB:-0}" = "1" ]; then
    return 0
fi

# --- Safety guards --------------------------------------------------------
#
# Everything we remove is expressed as "${HOME}/..." paths. If $HOME is
# unset, empty, or points at an OS-owned location, those joins resolve to
# absolute system paths (e.g. `rm -rf "/Library/Application Support/..."`
# on macOS). Refuse before the first `rm`.
case "${HOME:-}" in
    "")
        error "HOME is unset or empty. Refusing to run - the uninstall would
target absolute system paths instead of your install."
        ;;
    "/"|"/root"|"/root/"|"/var/root"|"/var/root/")
        # These are sysadmin / service-account homes. Removing Freenet
        # artifacts there is legitimate only for a deliberate system-wide
        # cleanup, which this script is NOT designed for.
        error "HOME=${HOME} looks like a system/admin home directory. This
uninstaller targets user-level installs only. For a system-wide install,
use: $(sudo_freenet_cmd) service uninstall --system"
        ;;
esac

# Guard against well-meaning `sudo curl | sudo sh`: this script operates on
# the invoking user's home directory, so running under root silently wipes
# root's home rather than the user's. Use an absolute path for `id` so a
# shadowed ~/.local/bin/id can't lie to us about the effective user.
id_real_uid() {
    if [ -x /usr/bin/id ]; then
        /usr/bin/id -u 2>/dev/null
    elif [ -x /bin/id ]; then
        /bin/id -u 2>/dev/null
    else
        command -p id -u 2>/dev/null || printf ''
    fi
}

# On a Mac there is no override: root does not see the user's agents and node,
# but sudo keeps $HOME, so --purge would delete the data of a running node.
if [ "$(id_real_uid)" = "0" ] && [ "$(uname -s)" = "Darwin" ]; then
    error "Run this uninstaller without sudo: on macOS, Freenet runs as your own user."
fi
if [ "$(id_real_uid)" = "0" ] && [ -z "${FREENET_ALLOW_ROOT:-}" ]; then
    error "Do not run this uninstaller with sudo. The Freenet install lives in your own
home directory (~/.local/bin), not root's. Re-run without sudo, or set
FREENET_ALLOW_ROOT=1 if you really mean to uninstall root's install."
fi

# Parse flags
PURGE="${FREENET_PURGE:-0}"
KEEP_DATA="${FREENET_KEEP_DATA:-0}"
ASSUME_YES="0"

print_help() {
    cat <<'EOF'
Usage: uninstall.sh [--purge | --keep-data] [-y|--yes]

Removes Freenet from the current user's install: stops and removes the
user systemd service / launchd agent, deletes the freenet and fdev
binaries from every known install location (install.sh default
~/.local/bin, cargo install default ~/.cargo/bin, and
FREENET_INSTALL_DIR if set), and optionally purges data, config,
cache, and logs. On macOS it also stops Freenet.app and removes the
links the app put in /usr/local/bin.

Options:
  --purge         Also delete data, config, cache, and logs
  --keep-data     Keep data, config, cache, and logs (skip prompt)
  -y, --yes       Non-interactive: assume "keep data" when neither
                  --purge nor --keep-data is set

Equivalents via environment variables:
  FREENET_PURGE=1            same as --purge
  FREENET_KEEP_DATA=1        same as --keep-data
  FREENET_ALLOW_ROOT=1       permit running under sudo / as root (not on macOS)

For installs that were done with `cargo install freenet`, this script
still finds and removes the binary from ~/.cargo/bin. For Windows,
use `freenet.exe uninstall` from a user-level terminal.
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --purge)
            PURGE="1"
            ;;
        --keep-data)
            KEEP_DATA="1"
            ;;
        -y|--yes)
            ASSUME_YES="1"
            ;;
        -h|--help)
            print_help
            exit 0
            ;;
        *)
            error "Unknown option: $1"
            ;;
    esac
    shift
done

if [ "$PURGE" = "1" ] && [ "$KEEP_DATA" = "1" ]; then
    error "--purge and --keep-data are mutually exclusive"
fi

# Detect OS so we know which service manager and data directories to touch.
OS="$(uname -s)"
case "$OS" in
    Linux)  OS=linux ;;
    Darwin) OS=macos ;;
    *)      error "Unsupported OS: $OS. For Windows, open PowerShell as the current user
and run: freenet.exe uninstall (or delete %LOCALAPPDATA%\\Freenet\\bin by hand)." ;;
esac

info "Freenet uninstaller (${OS})"

# --- Step 1: stop and remove the service ----------------------------------

removed_service=""

if [ "$OS" = "linux" ]; then
    stop_user_service
    # System-wide services - leave alone by default; need sudo.
    if [ -f "$SYSTEM_UNIT" ]; then
        warn_system_unit
    fi
    for runit_dir in "$RUNIT_SV_DIR" "$RUNIT_ARTIX_SV_DIR"; do
        if is_our_runit_service "$runit_dir"; then
            warn_runit_service "$runit_dir"
        fi
    done
    if has_openrc_system_service; then
        warn_openrc_service
    fi
elif [ "$OS" = "macos" ]; then
    stop_mac_freenet
fi

# --- Step 1b: remove the freenet:// link handler (Linux) -------------------
#
# `freenet service install` registers a desktop entry for freenet:// links
# (crates/core/src/bin/commands/url_handler.rs). Remove it only if it carries
# Freenet's marker line, and remove only Freenet's own association line from
# mimeapps.list, leaving every other entry in that file untouched.

removed_handler="0"
if [ "$OS" = "linux" ]; then
    # Relative XDG_* values are invalid per the spec and ignored, as the Rust
    # side ignores them.
    case "${XDG_DATA_HOME:-}" in /*) data_home="$XDG_DATA_HOME" ;; *) data_home="${HOME}/.local/share" ;; esac
    case "${XDG_CONFIG_HOME:-}" in /*) config_home="$XDG_CONFIG_HOME" ;; *) config_home="${HOME}/.config" ;; esac
    APPS_DIR="${data_home}/applications"
    DESKTOP_ENTRY="${APPS_DIR}/freenet-url-handler.desktop"
    handler_is_ours="1"
    if [ -f "$DESKTOP_ENTRY" ]; then
        if grep -qx 'X-Freenet-Managed=true' "$DESKTOP_ENTRY"; then
            rm -f "$DESKTOP_ENTRY"
            info "Removed ${DESKTOP_ENTRY}"
            removed_handler="1"
            if has_cmd update-desktop-database; then
                update-desktop-database -q "$APPS_DIR" >/dev/null 2>&1 || true
            fi
        else
            # Someone else's file at our path: it, and the association
            # naming it, are not ours to remove.
            handler_is_ours="0"
        fi
    fi
    # Surrounding whitespace and a CR are tolerated, as in the Rust copy.
    HANDLER_LINE='^[[:space:]]*x-scheme-handler/freenet=freenet-url-handler\.desktop;\{0,1\}[[:space:]]*$'
    # The current XDG location, and the one older xdg-utils wrote to.
    for MIMEAPPS in "${config_home}/mimeapps.list" "${APPS_DIR}/mimeapps.list"; do
        if [ "$handler_is_ours" = "1" ] && [ -f "$MIMEAPPS" ] && grep -q "$HANDLER_LINE" "$MIMEAPPS"; then
            # Rewrite the real file (following a dotfile-manager symlink)
            # through a temp file in ITS directory, then rename it into place:
            # atomic, so a failure never leaves a truncated list, and the
            # symlink itself is untouched.
            target="$(readlink -f "$MIMEAPPS" 2>/dev/null || echo "$MIMEAPPS")"
            if ! tmp_list="$(mktemp "${target}.freenet-XXXXXX" 2>/dev/null)"; then
                warn "Could not create a temp file; left the freenet:// line in ${MIMEAPPS}"
                continue
            fi
            # grep -v exits 1 when it prints nothing (the file held only our
            # line); that is still success. Exit 2 is a read error: keep the
            # user's file.
            grep_status=0
            grep -v "$HANDLER_LINE" "$MIMEAPPS" > "$tmp_list" || grep_status=$?
            # Keep the file's mode (best effort: busybox chmod has no
            # --reference, and then the list simply becomes 0600).
            chmod --reference="$target" "$tmp_list" 2>/dev/null || true
            if [ "$grep_status" -le 1 ] && mv -f "$tmp_list" "$target"; then
                info "Removed the freenet:// association from ${MIMEAPPS}"
                removed_handler="1"
            else
                warn "Could not rewrite ${MIMEAPPS}; left it unchanged"
            fi
            rm -f "$tmp_list"
        fi
    done
fi

# --- Step 2: remove binaries from every known install location ------------

removed_binaries="0"
remove_binary() {
    # $1: path
    if [ -e "$1" ]; then
        rm -f "$1" && info "Removed $1"
        removed_binaries="1"
    fi
}

# Build the ordered list of directories to scan for binaries. If
# FREENET_INSTALL_DIR was used at install time, it's the only directory
# install.sh wrote to, so the user expects it to be cleaned up here too.
# Always include the two default user-level locations as well, since a
# user may have installed multiple times in different ways.
install_dirs="${HOME}/.local/bin ${HOME}/.cargo/bin"
if [ -n "${FREENET_INSTALL_DIR:-}" ]; then
    install_dirs="${FREENET_INSTALL_DIR} ${install_dirs}"
fi

# Iterate install locations with a for-loop (not a pipe to `while read`) so
# that updates to `removed_binaries` survive into the summary step - the
# pipe variant runs the while-body in a subshell under POSIX sh.
for dir in $install_dirs; do
    [ -d "$dir" ] || continue
    if [ "$OS" = "macos" ]; then remove_cli_links "$dir"; fi
    for bin in freenet fdev freenet-service-wrapper.sh; do
        case "$links_left" in *" $(shell_quote "${dir}/${bin}")"*) continue ;; esac
        remove_binary "${dir}/${bin}"
    done
done

if [ "$OS" = "macos" ]; then
    remove_cli_links /usr/local/bin
fi

# --- Step 3: decide whether to purge data ---------------------------------

should_purge() {
    if [ "$PURGE" = "1" ]; then
        return 0
    fi
    if [ "$KEEP_DATA" = "1" ]; then
        return 1
    fi
    if [ "$ASSUME_YES" = "1" ]; then
        return 1 # default to keep when non-interactive
    fi
    if [ ! -t 0 ]; then
        info "Non-interactive session; keeping data/config/logs. Pass --purge to remove them."
        return 1
    fi
    printf "Also remove all Freenet data, config, and logs? [y/N] "
    read -r answer || answer=""
    case "$answer" in
        y|Y|yes|YES) return 0 ;;
        *)           return 1 ;;
    esac
}

removed_data="0"
if should_purge; then
    if [ "$OS" = "macos" ]; then
        # Again, because the question above may have been answered much later.
        # And root's: sudo keeps $HOME on a Mac, so a node started with it uses
        # this user's directories.
        mac_ensure_stopped "$(id -u) 0" "The data was not removed."
    else
        linux_ensure_stopped
    fi
    info "Removing data, config, cache, and logs..."
    if [ "$OS" = "linux" ]; then
        # The `directories` crate lowercases the application name on Linux
        # (`project_dirs_from` → `trim_and_lowercase_then_replace_spaces`),
        # so `ProjectDirs::from("", "The Freenet Project Inc", "Freenet")`
        # resolves to lowercase `freenet` paths - not the uppercase
        # `Freenet` that earlier versions of these docs mistakenly used.
        rm -rf \
            "${HOME}/.local/share/freenet" \
            "${HOME}/.config/freenet" \
            "${HOME}/.cache/freenet" \
            "${HOME}/.local/state/freenet"
    else
        # macOS: `directories` crate uses a dotted bundle ID under Application
        # Support and Caches, and lowercase `freenet` under Logs.
        rm -rf \
            "${HOME}/Library/Application Support/The-Freenet-Project-Inc.Freenet" \
            "${HOME}/Library/Caches/The-Freenet-Project-Inc.Freenet" \
            "${HOME}/Library/Caches/The-Freenet-Project-Inc.freenet" \
            "${HOME}/Library/Logs/freenet"
    fi
    success "Data removed."
    removed_data="1"
else
    info "Keeping data directories. You can remove them later manually."
fi

# --- Summary --------------------------------------------------------------

left_to_do="0"
if [ -n "$links_left" ]; then
    left_to_do="1"
    warn "Freenet.app's command-line links need your password to remove. Run:
         sudo rm${links_left}"
fi
if [ "$OS" = "macos" ]; then
    for app in /Applications/Freenet.app "${HOME}/Applications/Freenet.app"; do
        if [ -d "$app" ]; then
            left_to_do="1"
            info "To finish, move ${app} to the Trash."
        fi
    done
fi

if [ "$left_to_do" = "1" ]; then
    info "Almost done: follow the steps above to finish removing Freenet."
elif [ -z "$removed_service" ] && [ "$removed_binaries$removed_handler$removed_data" = "000" ]; then
    info "Nothing to uninstall - Freenet does not appear to be installed for this user."
else
    success "Freenet uninstalled."
fi
