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
# crates/core/src/bin/commands/service/mac_service.rs, and
# scripts/mac-process-cases.txt tests that both recognise the same processes.

MAC_AGENTS="org.freenet.node org.freenet.Freenet"

# The subcommands that run neither a node nor the app, so the command exits by
# itself. A test in mac_service.rs compares this with the real command line.
MAC_PASSING="service update uninstall open secrets verify-release build-info set-telemetry-preference help"

# Print the arguments on one line.
mac_join() {
    printf '%s\n' "$*"
}

# Print the executable that pid $1 runs. Returns 1 if the process is gone, and 2
# if it exists but `ps` keeps failing.
mac_comm() {
    for mc_try in 1 2 3; do
        mc_comm=$(ps -ww -o comm= -p "$1" 2>/dev/null) || mc_comm=""
        if [ -n "$mc_comm" ]; then
            printf '%s\n' "$mc_comm"
            return 0
        fi
        # It also fails on a process of root's, which does exist.
        mc_error=$(LC_ALL=C kill -0 "$1" 2>&1) || case "$mc_error" in
            *"o such process"*) return 1 ;;
        esac
        [ "$mc_try" = 3 ] || sleep 1
    done
    return 2
}

# Print what the process with the executable $1 and the command line $2 is:
# "app" for Freenet.app's menu bar process, "node" for a node, "own" for a node
# with its own port or directories, "unsure" for what is probably a node but could
# be a command that exits by itself (counted as running, never stopped), nothing
# for one that surely is.
# $1 is empty if unknown.
mac_kind() {
    MK_COMM=$1 MK_COMMAND=$2 MK_PASSING=$MAC_PASSING LC_ALL=C awk '
    function is_version(word) { return word ~ /^(--version|-v|-V)$/ }
    function is_help(word) { return word ~ /^(--help|-h)$/ }
    function runs_a_node(word) { return word ~ /^(network|local)$/ }
    # What exe does with these arguments; "" if Freenet has no such arguments.
    function kind(exe, args,    in_app, n, arg, i, first, runs, launch, doubt) {
        in_app = exe ~ /^\/.*\.app\/Contents\/MacOS\/freenet-bin$/
        n = split(args, arg)
        # LaunchServices starts the app with no arguments; anywhere else a bare
        # `freenet` runs a node.
        if (n == 0) return in_app ? "app" : "node"
        if (arg[1] !~ /^-/ && !(arg[1] in subcommand)) return ""
        # `ps` does not quote, so any word after an option can be part of its
        # value, as in --data-dir "/x/my update". Only the words before that are
        # certain, and only they can show that this is not a node: a node taken
        # for something else would have its data purged under it. `freenet -v`
        # prints the version, but `freenet -v network` runs a node.
        first = 1
        while (first <= n && is_version(arg[first])) first++
        if (first > n || is_help(arg[first])) return "passing"
        runs = runs_a_node(arg[first])
        if (!runs && (arg[first] in subcommand))
            return arg[first] == "service" && arg[first + 1] == "run-wrapper" ? "app" : "passing"
        if (runs && (is_help(arg[first + 1]) || is_version(arg[first + 1]))) return "passing"
        # macOS can add options of its own to an app launch.
        launch = in_app && arg[first] ~ /^(-psn_|-Apple|-NS)/
        doubt = 0
        for (i = first + 1; i <= n; i++) {
            if (arg[i] ~ /^--/ || (arg[i] in subcommand)) launch = 0
            if (is_help(arg[i]) || is_version(arg[i])) doubt = 1
            if (!runs && (arg[i] in subcommand) && !runs_a_node(arg[i])) doubt = 1
        }
        if (launch) return "app"
        return doubt ? "unsure" : "node"
    }
    function report(found) {
        if ((found == "node" || found == "unsure") && command ~ /[ \t]--(ws-api-port|config-dir|data-dir)([= \t]|$)/)
            found = "own"
        if (found != "" && found != "passing") print found
        exit
    }
    BEGIN {
        comm = ENVIRON["MK_COMM"]
        command = ENVIRON["MK_COMMAND"]
        n = split(ENVIRON["MK_PASSING"] " network local", names)
        for (i = 1; i <= n; i++) subcommand[names[i]] = 1

        # macOS reports the whole path of the executable, which settles where
        # the arguments begin.
        rest = substr(command, length(comm) + 1)
        if (comm != "" && index(command, comm) == 1 && rest ~ /^([ \t]|$)/)
            report(kind(comm, rest))

        # Otherwise try every place where its path can end, since `ps` does not
        # quote and a directory can be named "freenet apps". The first one with
        # arguments Freenet has decides; a later one is a path among those.
        exe = ""
        rest = command
        while (match(rest, (exe == "" ? "(^|/)" : "/") "freenet(-bin)?([ \t]|$)")) {
            exe = exe substr(rest, 1, RSTART + RLENGTH - 1)
            rest = substr(rest, RSTART + RLENGTH)
            path = exe
            sub(/[ \t]$/, "", path)
            if (path !~ /^(\/|\.\/|\.\.\/)/ && path ~ /[ \t]/) continue
            found = kind(path, rest)
            if (found != "") report(found)
        }
    }'
}

# Print "<kind> <pid>" for each of this user's Freenet processes. The kinds are
# those of mac_kind, "updater" for the script that replaces Freenet.app during
# an update and reopens it, and "reopening" for one that exited while we looked.
#
# With the argument "purge" also those of root: sudo keeps $HOME on a Mac, so a
# node started with it uses this user's directories.
#
# One listing for all of them, so an updater cannot reopen the app and exit
# between a look for apps and a look for updaters.
mac_processes() {
    mp_list=$(ps -A -ww -o uid= -o pid= -o stat= -o command= 2>/dev/null) || mp_list=""
    [ -n "$mp_list" ] || error "Could not list processes, so cannot tell whether Freenet is running."
    # A process whose state starts with Z has exited.
    printf '%s\n' "$mp_list" | LC_ALL=C awk -v uid="$(id -u)" -v purge="${1:-}" '
        ($1 == uid || (purge != "" && $1 == 0)) && $3 !~ /^Z/ {
            pid = $2
            sub(/^[ \t]*[^ \t]+[ \t]+[^ \t]+[ \t]+[^ \t]+[ \t]+/, "")
            if (/(^|\/)freenet(-bin)?([ \t]|$)/ || /\/macos-bundle-updater\.sh /) print pid, $0
        }' | while IFS=' ' read -r mp_pid mp_command; do
        mp_status=0
        mp_comm=$(mac_comm "$mp_pid") || mp_status=$?
        # An editor or `tail` naming the files is not Freenet. A process that
        # exists but cannot be inspected (2) counts as what it looks like.
        case "$mp_status:$mp_command" in
            1:*"/macos-bundle-updater.sh "*) echo "reopening $mp_pid"; continue ;;
            1:*) continue ;;
            2:*"/macos-bundle-updater.sh "*) echo "updater $mp_pid"; continue ;;
        esac
        case "$mp_status:${mp_comm##*/}" in
            0:bash | "0:(bash)" | "0:bash <defunct>") # the last two: it just exited
                case "$mp_command" in
                    *"/macos-bundle-updater.sh "*) echo "updater $mp_pid" ;;
                esac
                continue
                ;;
            2:*|0:freenet|0:freenet-bin) ;;
            *) continue ;;
        esac
        mp_kind=$(mac_kind "$mp_comm" "$mp_command")
        [ -z "$mp_kind" ] || echo "$mp_kind $mp_pid"
    done
}

# Print the pids of the kinds in $1 from the mac_processes output $2.
mac_pids() {
    printf '%s\n' "$2" | awk -v kinds=" $1 " 'index(kinds, " " $1 " ") { print $2 }'
}

# True if pid $2 is, as far as `ps` can tell now, a process of kind $1.
mac_is() {
    mi_comm=$(mac_comm "$2") || return 1
    case "${mi_comm##*/}" in freenet|freenet-bin) ;; *) return 1 ;; esac
    mi_command=$(ps -ww -o command= -p "$2" 2>/dev/null) || return 1
    [ "$(mac_kind "$mi_comm" "$mi_command")" = "$1" ]
}

# When pid $1 started, as one word; empty if it has exited, even if its parent
# has not noticed yet (state Z).
mac_started() {
    LC_ALL=C ps -o stat= -o lstart= -p "$1" 2>/dev/null |
        awk '$1 !~ /^Z/ { $1 = ""; gsub(/ +/, "_"); print }'
}

# SIGTERM the pids after $2 that are still of kind $2, wait up to $1 seconds,
# then SIGKILL those that are still the same process.
mac_terminate() {
    mt_wait=$1
    mt_kind=$2
    shift 2
    mt_targets=""
    for mt_pid in "$@"; do
        mt_started=$(mac_started "$mt_pid")
        [ -n "$mt_started" ] || continue
        # The list can be old by now, and the pid another program's.
        mac_is "$mt_kind" "$mt_pid" || continue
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
    for mt_pid in $mt_alive; do
        # Start times are whole seconds, so check this as well.
        if mac_is "$mt_kind" "$mt_pid"; then kill -KILL "$mt_pid" 2>/dev/null || true; fi
    done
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
    done
    # bootout can return while the node is still shutting down.
    ra_wait=30
    while [ "$ra_wait" -gt 0 ]; do
        ra_left=""
        for ra_label in $MAC_AGENTS; do
            if mac_agent_loaded "$ra_label"; then ra_left=1; fi
        done
        [ -n "$ra_left" ] || break
        sleep 1
        ra_wait=$((ra_wait - 1))
    done
    for ra_label in $MAC_AGENTS; do
        ra_plist="${HOME}/Library/LaunchAgents/${ra_label}.plist"
        [ -f "$ra_plist" ] || continue
        # Without its plist, an agent that is still loaded would be harder to
        # find and unload. stop_mac_processes reports it.
        if mac_agent_loaded "$ra_label"; then continue; fi
        rm -f "$ra_plist"
        info "Removed ${ra_plist}"
        removed_service="launchd"
    done
}

# Stop Freenet.app and orphaned nodes. Sets removed_service if it stopped any,
# and fails if a node is still running afterwards. $1 is what mac_processes
# printed before the agents were unloaded: an update may have been running then.
stop_mac_processes() {
    sm_reopening=$(mac_pids "updater reopening" "$1")
    for sm_round in 1 2 3; do
        sm_now=$(mac_processes) || exit 1
        sm_apps=$(mac_pids app "$sm_now")
        sm_updaters=$(mac_pids updater "$sm_now")
        if [ -n "$(mac_pids "updater reopening" "$sm_now")" ]; then
            sm_reopening=1
        elif [ -n "$sm_apps" ]; then
            # The updater is done, so what it reopened is among these.
            sm_reopening=""
        elif [ -z "$sm_reopening" ]; then
            break
        fi
        if [ -n "$sm_apps" ]; then
            info "Stopping Freenet.app..."
            # shellcheck disable=SC2086  # one argument per pid
            mac_terminate 25 app $sm_apps
            removed_service="Freenet.app"
        fi
        [ -n "$sm_reopening" ] || continue
        # An update replaces the app and reopens it. Killing it could leave no
        # app; let it finish and stop what it opened.
        info "Waiting for an update to finish (round ${sm_round})..."
        sm_left=60
        while [ -n "$sm_updaters" ] && [ "$sm_left" -gt 0 ]; do
            sleep 1
            sm_left=$((sm_left - 1))
            sm_now=$(mac_processes) || exit 1
            sm_updaters=$(mac_pids updater "$sm_now")
        done
        [ -z "$sm_updaters" ] || continue
        # `open` returns before the app is in the process table.
        sm_left=20
        while [ "$sm_left" -gt 0 ]; do
            sm_now=$(mac_processes) || exit 1
            [ -z "$(mac_pids app "$sm_now")" ] || break
            sleep 1
            sm_left=$((sm_left - 1))
        done
        # The update may have failed, so this is not an error.
        [ "$sm_left" -gt 0 ] ||
            warn "Freenet.app was being updated and may still open. If it does, run this again."
        sm_reopening=""
    done

    # Nodes left behind by something that no longer runs. One that launchd
    # itself runs is another agent's, so without launchd's list stop none.
    sm_now=$(mac_processes) || exit 1
    sm_nodes=$(mac_pids node "$sm_now")
    sm_jobs=$(launchctl list 2>/dev/null) || sm_jobs=""
    case "$sm_jobs" in
        PID*) ;;
        *) sm_nodes="" ;;
    esac
    for sm_pid in $sm_nodes; do
        [ "$(ps -o ppid= -p "$sm_pid" 2>/dev/null | tr -d ' ')" = "1" ] || continue
        if printf '%s\n' "$sm_jobs" | awk '{ print $1 }' | grep -qx "$sm_pid"; then continue; fi
        info "Stopping the Freenet node with pid ${sm_pid}..."
        mac_terminate 45 node "$sm_pid"
        removed_service="${removed_service:-node}"
    done

    sm_now=$(mac_processes) || exit 1
    # shellcheck disable=SC2046  # one argument per pid
    sm_all=$(mac_join $(mac_pids "app node unsure" "$sm_now"))
    [ -z "$sm_all" ] || error "Freenet is still running (pid ${sm_all}).
Stop it with \`kill ${sm_all}\`, then run this again. Its programs and data were not removed."
    # Either of these could start Freenet again.
    [ -z "$(mac_pids updater "$sm_now")" ] ||
        error "An update of Freenet.app is still being installed. Wait a minute, then run this again."
    [ -z "$(mac_pids reopening "$sm_now")" ] ||
        error "An update has just finished and is opening Freenet.app. Run this again."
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
    before=$(mac_processes) || exit 1
    remove_mac_agents
    stop_mac_processes "$before"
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
        # Even one with its own --data-dir: its config, logs and cache can still
        # be in the directories removed below.
        data_now=$(mac_processes purge) || exit 1
        # shellcheck disable=SC2046  # one argument per pid
        data_users=$(mac_join $(mac_pids "app node unsure own updater reopening" "$data_now"))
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
