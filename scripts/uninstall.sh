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

# --- macOS helpers ---------------------------------------------------------
#
# Freenet.app opened from Finder is not a launchd job of ours, so unloading the
# agents does not stop it. These follow
# crates/core/src/bin/commands/service/mac_service.rs.

MAC_AGENTS="org.freenet.node org.freenet.Freenet"

# Print the arguments on one line.
mac_join() {
    printf '%s\n' "$*"
}

# Print this user's pids whose command line matches the ERE $1.
mac_pgrep() {
    mg_status=0
    mg_found=$(pgrep -f -u "$(id -u)" "$1" 2>/dev/null) || mg_status=$?
    # 1 means no match; anything else means we do not know.
    [ "$mg_status" -le 1 ] || error "Could not list processes, so cannot tell whether Freenet is running."
    [ -z "$mg_found" ] || printf '%s\n' "$mg_found"
}

# Print the name of the executable that pid $1 runs.
mac_executable() {
    me_comm=$(ps -ww -o comm= -p "$1" 2>/dev/null) || return 0
    printf '%s\n' "${me_comm##*/}"
}

# Print what a freenet command line is: "app" for Freenet.app's menu bar
# process, "node" for a node, nothing for a passing command.
mac_kind() {
    case "$1" in
        *.app/Contents/MacOS/freenet-bin|*".app/Contents/MacOS/freenet-bin "*)
            mac_args_kind 1 "${1#*.app/Contents/MacOS/freenet-bin}"
            return 0
            ;;
    esac
    # `ps` does not quote, and a directory can be named "freenet apps", so try
    # every place where the path of the executable may end.
    printf '%s\n' "$1" | awk '{
        rest = $0
        exe = ""
        while (match(rest, (exe == "" ? "(^|/)" : "/") "freenet(-bin)?( |$)")) {
            exe = exe substr(rest, 1, RSTART + RLENGTH - 1)
            rest = substr(rest, RSTART + RLENGTH)
            path = exe
            sub(/ $/, "", path)
            if (path ~ /^(\/|\.\/|\.\.\/)/ || path !~ / /) print rest
        }
    }' | while IFS= read -r mk_args; do
        mk_found=$(mac_args_kind 0 "$mk_args")
        if [ -n "$mk_found" ]; then
            printf '%s\n' "$mk_found"
            break
        fi
    done
}

# mac_kind for the arguments $2; $1 is 1 if the executable is Freenet.app's. The
# parentheses keep `set -f` in here.
mac_args_kind() (
    set -f
    args=${2# }
    case "$args" in
        "")
            # LaunchServices starts the app with no arguments; anywhere else a
            # bare `freenet` runs a node.
            if [ "$1" = "1" ]; then echo app; else echo node; fi
            exit 0
            ;;
        "service run-wrapper"*) echo app; exit 0 ;;
        network|"network "*|local|"local "*) echo node; exit 0 ;;
        -*) ;;
        *) exit 0 ;;
    esac
    # Options first. With no subcommand they run a node.
    for token in $args; do
        case "$token" in
            network|local) echo node; exit 0 ;;
            service|update|uninstall|open|secrets|verify-release|build-info) exit 0 ;;
            set-telemetry-preference|help|--help|-h|--version|-V) exit 0 ;;
        esac
    done
    case "$1:$args" in
        1:-psn_*|1:-Apple*|1:-NS*) echo app ;; # added by macOS
        *) echo node ;;
    esac
)

# Print the pids of this user's Freenet processes of kind $1. An editor or
# `tail` naming the binary is not one.
mac_pids() {
    mp_found=$(mac_pgrep '(^|/)freenet(-bin)?($|[[:space:]])') || exit 1
    for mp_pid in $mp_found; do
        case "$(mac_executable "$mp_pid")" in
            freenet|freenet-bin) ;;
            *) continue ;;
        esac
        mp_command=$(ps -ww -o command= -p "$mp_pid" 2>/dev/null) || continue
        if [ "$(mac_kind "$mp_command")" = "$1" ]; then printf '%s\n' "$mp_pid"; fi
    done
}

# Nodes that are not a separate instance with its own port or directories.
mac_default_nodes() {
    mn_pids=$(mac_pids node) || exit 1
    for mn_pid in $mn_pids; do
        mn_command=$(ps -ww -o command= -p "$mn_pid" 2>/dev/null) || continue
        printf '%s\n' "$mn_command" | grep -Eq -- ' --(ws-api-port|config-dir|data-dir)([= ]|$)' ||
            printf '%s\n' "$mn_pid"
    done
}

# The script that replaces Freenet.app during an update and reopens it.
mac_updaters() {
    mu_pids=$(mac_pgrep '/macos-bundle-updater\.sh ') || exit 1
    for mu_pid in $mu_pids; do
        if [ "$(mac_executable "$mu_pid")" = "bash" ]; then printf '%s\n' "$mu_pid"; fi
    done
}

# When pid $1 started, as one word; empty if it is gone.
mac_started() {
    LC_ALL=C ps -o lstart= -p "$1" 2>/dev/null | tr -s ' ' '_'
}

# SIGTERM the pids after $1, wait up to $1 seconds, then SIGKILL those that are
# still the same process.
mac_terminate() {
    mt_wait=$1
    shift
    mt_targets=""
    for mt_pid in "$@"; do
        mt_started=$(mac_started "$mt_pid")
        [ -n "$mt_started" ] || continue
        kill -TERM "$mt_pid" 2>/dev/null || true
        mt_targets="${mt_targets} ${mt_pid}=${mt_started}"
    done
    while :; do
        mt_alive=""
        for mt_target in $mt_targets; do
            if [ "$(mac_started "${mt_target%%=*}")" = "${mt_target#*=}" ]; then
                mt_alive="${mt_alive} ${mt_target%%=*}"
            fi
        done
        [ -n "$mt_alive" ] || return 0
        [ "$mt_wait" -gt 0 ] || break
        sleep 1
        mt_wait=$((mt_wait - 1))
    done
    # shellcheck disable=SC2086  # one argument per pid
    kill -KILL $mt_alive 2>/dev/null || true
    sleep 1
}

# True if launchd has the agent labelled $1 loaded.
mac_agent_loaded() {
    launchctl print "gui/$(id -u)/$1" >/dev/null 2>&1
}

# Unload both agents, by label in case the plist is already gone, and remove
# their plists. Sets removed_service if there was one.
remove_mac_agents() {
    for ra_label in $MAC_AGENTS; do
        ra_plist="${HOME}/Library/LaunchAgents/${ra_label}.plist"
        if mac_agent_loaded "$ra_label"; then
            info "Stopping the launchd agent ${ra_label}..."
            launchctl bootout "gui/$(id -u)/${ra_label}" >/dev/null 2>&1 || true
            removed_service="launchd"
        elif [ -f "$ra_plist" ]; then
            # Perhaps loaded outside the GUI session, or by an older macOS.
            launchctl unload "$ra_plist" >/dev/null 2>&1 || true
        fi
        if [ -f "$ra_plist" ]; then
            rm -f "$ra_plist"
            info "Removed ${ra_plist}"
            removed_service="launchd"
        fi
    done
    # bootout can return while the node is still shutting down.
    ra_wait=30
    while [ "$ra_wait" -gt 0 ]; do
        ra_left=""
        for ra_label in $MAC_AGENTS; do
            if mac_agent_loaded "$ra_label"; then ra_left=1; fi
        done
        [ -n "$ra_left" ] || return 0
        sleep 1
        ra_wait=$((ra_wait - 1))
    done
}

# Stop Freenet.app and orphaned nodes. Sets removed_service if it stopped any,
# and fails if a node is still running afterwards.
stop_mac_processes() {
    for sm_round in 1 2 3; do
        sm_apps=$(mac_pids app) || exit 1
        if [ -n "$sm_apps" ]; then
            info "Stopping Freenet.app..."
            # shellcheck disable=SC2086  # one argument per pid
            mac_terminate 25 $sm_apps
            removed_service="Freenet.app"
        fi
        sm_updaters=$(mac_updaters) || exit 1
        [ -n "$sm_updaters" ] || break
        # An update replaces the app and reopens it. Killing it could leave no
        # app; let it finish and stop what it opened.
        info "Waiting for an update to finish (round ${sm_round})..."
        sm_left=60
        while [ "$sm_left" -gt 0 ] && [ -n "$(mac_updaters)" ]; do
            sleep 1
            sm_left=$((sm_left - 1))
        done
        sleep 2
    done

    # Nodes left behind by something that no longer runs. One that launchd
    # itself runs is another agent's, so without launchd's list stop none.
    sm_nodes=$(mac_default_nodes) || exit 1
    sm_jobs=$(launchctl list 2>/dev/null) || sm_jobs=""
    case "$sm_jobs" in
        PID*) ;;
        *) sm_nodes="" ;;
    esac
    for sm_pid in $sm_nodes; do
        [ "$(ps -o ppid= -p "$sm_pid" 2>/dev/null | tr -d ' ')" = "1" ] || continue
        if printf '%s\n' "$sm_jobs" | awk '{ print $1 }' | grep -qx "$sm_pid"; then continue; fi
        info "Stopping the Freenet node with pid ${sm_pid}..."
        mac_terminate 45 "$sm_pid"
        removed_service="${removed_service:-node}"
    done

    sm_nodes=$(mac_default_nodes) || exit 1
    sm_apps=$(mac_pids app) || exit 1
    # shellcheck disable=SC2086  # one argument per pid
    sm_all=$(mac_join $sm_apps $sm_nodes)
    [ -z "$sm_all" ] || error "Freenet is still running (pid ${sm_all}).
Stop it with \`kill ${sm_all}\`, then run this again. Its programs and data were not removed."
    # Either of these could start Freenet again.
    sm_updaters=$(mac_updaters) || exit 1
    [ -z "$sm_updaters" ] || error "An update of Freenet.app is still being installed. Wait a minute, then run this again."
    for sm_label in $MAC_AGENTS; do
        if mac_agent_loaded "$sm_label"; then
            error "launchd did not unload the Freenet agent.
Run \`launchctl bootout gui/$(id -u)/${sm_label}\` to see why, then run this again."
        fi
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

# Remove Freenet.app's links from the directory $1. Sets links_left to the ones
# that need an administrator, quoted for a shell.
remove_cli_links() {
    links_left=""
    for rl_pair in freenet:freenet-bin fdev:fdev; do
        rl_link="$1/${rl_pair%%:*}"
        is_app_cli_link "$rl_link" "${rl_pair#*:}" || continue
        if rm -f "$rl_link" 2>/dev/null; then
            info "Removed ${rl_link}"
            removed_binaries="1"
        else
            links_left="${links_left} '${rl_link}'"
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
  FREENET_ALLOW_ROOT=1       permit running under sudo / as root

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
    # User-level systemd unit
    if has_cmd systemctl && systemctl --user status freenet.service >/dev/null 2>&1; then
        info "Stopping user systemd service..."
        systemctl --user stop freenet.service >/dev/null 2>&1 || true
        systemctl --user disable freenet.service >/dev/null 2>&1 || true
        removed_service="user systemd"
    fi
    # Unit file (may exist even if service never ran)
    UNIT="${HOME}/.config/systemd/user/freenet.service"
    if [ -f "$UNIT" ]; then
        rm -f "$UNIT"
        info "Removed ${UNIT}"
        removed_service="${removed_service:-user systemd}"
    fi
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
    # org.freenet.node is install.sh's and `freenet service install`'s agent,
    # org.freenet.Freenet is Freenet.app's Launch at Login.
    remove_mac_agents
    stop_mac_processes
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
    for bin in freenet fdev freenet-service-wrapper.sh; do
        remove_binary "${dir}/${bin}"
    done
done

links_left=""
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
        # Even one with its own --data-dir: its config, logs and cache can still
        # be in the directories removed below.
        data_nodes=$(mac_pids node) || exit 1
        data_apps=$(mac_pids app) || exit 1
        data_updaters=$(mac_updaters) || exit 1
        # shellcheck disable=SC2086  # one argument per pid
        data_users=$(mac_join $data_nodes $data_apps $data_updaters)
        [ -z "$data_users" ] || error "Freenet may be using the data (pid ${data_users}), so it was not removed.
Stop it, then run this again."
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
