#!/bin/bash
# End-to-end check of Freenet.app on macOS: starting it, its menu bar icon,
# Launch at Login, and the freenet:// scheme handler (#5726, #6093).
#
# Builds an unsigned single-architecture Freenet.app with the real
# package-macos.sh, registers it with LaunchServices, and checks that:
#   1. Info.plist declares the freenet URL scheme;
#   2. LaunchServices resolves freenet:// links to this bundle;
#   2b. a fresh install starts through LaunchServices;
#   2c. its menu bar icon is really on screen, and it registers a
#      Launch-at-Login agent;
#   2d. an agent from before #6093 still starts the app with an icon, and is
#      repaired without the wrapper killing itself;
#   3. `open freenet://...` launches the app and the menu-bar wrapper
#      handles the link (its log records the outcome), for a valid link and
#      an invalid one, and that a second link reaches the RUNNING instance
#      rather than a second copy;
#   4. launchd's wrapper, started from the repaired agent, shows the icon and
#      receives links.
#   5. a new install asks for an administrator password to put freenet on PATH,
#      and an app reopened by the bundle updater never does, but still starts
#      its node (#5321).
#   6. `freenet service status`, `stop`, `start`, `restart`, `disable`, `uninstall` and
#      `freenet uninstall` act on the running app, and so does Quit in its menu.
#   7. the app run from its disk image registers nothing that would break when
#      the image is ejected, and the installed app still registers itself.
#
# The icon checks only prove anything on macOS 26 or later, so it fails on
# anything older.
#
# Usage: scripts/macos-url-scheme-e2e.sh <path-to-freenet-binary>
# Runs on a macOS CI runner. It launches Freenet.app (which starts a node)
# and quits it at the end.

set -euo pipefail

if [[ "$(uname -s)" != "Darwin" ]]; then
    echo "macos-url-scheme-e2e.sh: requires macOS" >&2
    exit 1
fi

# It replaces ~/Applications/Freenet.app, kills the running Freenet wrapper,
# rewrites the Launch-at-Login agent, makes /usr/local/bin root-only and sets
# session-wide launchctl variables:
# fine on a throwaway CI runner, destructive on a developer's Mac.
if [[ -z "${CI:-}" ]]; then
    echo "macos-url-scheme-e2e.sh: refusing to run outside CI (set CI=1 on a throwaway machine)" >&2
    exit 1
fi

# The wrapper, however it was started: LaunchServices passes no arguments,
# launchd passes the subcommand. Must not match `freenet-bin network`.
RUN_WRAPPER='Freenet.app/Contents/MacOS/freenet-bin( service run-wrapper)?$'
NODE='Freenet.app/Contents/MacOS/freenet-bin network'

cleanup() {
    for var in FREENET_OPEN_DRY_RUN FREENET_TELEMETRY_ENABLED DATA_DIR CONFIG_DIR; do
        launchctl unsetenv "$var" 2>/dev/null || true
    done
    pkill -f "$RUN_WRAPPER" 2>/dev/null || true
    pkill -f "$NODE" 2>/dev/null || true
}
trap cleanup EXIT

BIN="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
REPO="$(cd "$(dirname "$0")/.." && pwd)"
RIVER="raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv"
LSREGISTER=/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister
LOG_DIR="$HOME/Library/Logs/freenet"
# shellcheck source=scripts/hdiutil_retry.sh
source "$REPO/scripts/hdiutil_retry.sh"

fail() {
    echo "FAIL: $*" >&2
    echo "--- wrapper log ---" >&2
    cat "$LOG_DIR"/freenet-wrapper.*.log >&2 2>/dev/null || true
    echo "--- processes ---" >&2
    pgrep -fl 'freenet|Freenet' >&2 || true
    echo "--- ~/Library/Logs/freenet ---" >&2
    ls -la "$LOG_DIR" >&2 2>/dev/null || true
    # The node's own logs: the wrapper log above only says the node died
    # or stalled, not why (#6692). A missing file just fails the cat/tail,
    # which `|| true` tolerates.
    for f in "$LOG_DIR"/freenet.error*.log "$LOG_DIR"/freenet.error.log.last \
        "$LOG_DIR"/wrapper-stuck-status.json; do
        echo "--- $(basename "$f") ---" >&2
        cat "$f" >&2 2>/dev/null || true
    done
    for f in "$LOG_DIR"/freenet.[0-9]*.log; do
        echo "--- $(basename "$f") (last 200 lines) ---" >&2
        tail -n 200 "$f" >&2 2>/dev/null || true
    done
    echo "--- unified log (last 10m, Freenet + LaunchServices) ---" >&2
    log show --last 10m --style compact \
        --predicate 'process CONTAINS[c] "freenet" OR eventMessage CONTAINS[c] "org.freenet" OR eventMessage CONTAINS[c] "Freenet.app"' \
        2>/dev/null | grep -v 'com.apple.network' | tail -120 >&2 || true
    exit 1
}

OUT="$(mktemp -d)"
VERSION=0.0.0-ci FREENET_ARM64_BIN="$BIN" FREENET_X86_BIN="$BIN" \
    FREENET_SINGLE_ARCH_BUNDLE=1 CREATE_DMG=false OUTPUT_DIR="$OUT" \
    "$REPO/scripts/package-macos.sh"
# LaunchServices may ignore bundles under temp directories; install where a
# user would (per-user Applications folder, no admin needed).
mkdir -p "$HOME/Applications"
rm -rf "$HOME/Applications/Freenet.app"
ditto "$OUT/Freenet.app" "$HOME/Applications/Freenet.app"
APP="$HOME/Applications/Freenet.app"

# 1. The plist claims the scheme.
scheme="$(/usr/libexec/PlistBuddy -c 'Print :CFBundleURLTypes:0:CFBundleURLSchemes:0' \
    "$APP/Contents/Info.plist")"
[[ "$scheme" == "freenet" ]] || fail "Info.plist scheme is '$scheme'"
plutil -lint "$APP/Contents/Info.plist" >/dev/null || fail "Info.plist does not lint"
echo "ok - Info.plist declares the freenet scheme"

# 2. LaunchServices maps freenet:// to this bundle.
"$LSREGISTER" -f -R "$APP"
resolve_handler() {
    osascript -l JavaScript -e '
ObjC.import("AppKit");
var u = $.NSWorkspace.sharedWorkspace.URLForApplicationToOpenURL(
    $.NSURL.URLWithString("freenet://x"));
u.isNil() ? "" : u.path.js;'
}
# Registration reaches lsd asynchronously; give it time.
handler=""
for _ in $(seq 1 30); do
    handler="$(resolve_handler)"
    [[ -n "$handler" ]] && break
    sleep 1
done
if [[ -z "$handler" ]]; then
    "$LSREGISTER" -dump 2>/dev/null | grep -n -B3 -A3 -i 'freenet' | head -60 >&2 || true
    fail "LaunchServices has no handler for freenet://"
fi
[[ "$(cd "$handler" && pwd -P)" == "$(cd "$APP" && pwd -P)" ]] \
    || fail "freenet:// resolves to $handler, not $APP"
echo "ok - LaunchServices resolves freenet:// to the bundle"

# Session environment for apps LaunchServices and launchd start from now on.
# FREENET_OPEN_DRY_RUN: the handler prints instead of opening a browser.
# DATA_DIR / CONFIG_DIR: this is a DEBUG build, and debug builds only know a
# temp-dir default for these, which the service path refuses (a release
# build uses the platform directories); explicit directories sidestep that.
# FREENET_TELEMETRY_ENABLED: the app starts a real node; keep it out of the
# production telemetry. (Its auto-update is off because CI builds this binary
# with FREENET_GIT_IS_DIRTY=1 (set job-wide), so a newer release cannot swap the bundle out
# mid-test.)
mkdir -p "$OUT/data" "$OUT/config"
launchctl setenv FREENET_OPEN_DRY_RUN 1
launchctl setenv FREENET_TELEMETRY_ENABLED false
launchctl setenv DATA_DIR "$OUT/data"
launchctl setenv CONFIG_DIR "$OUT/config"

# Stops the app and its node, which outlives a killed wrapper. Repeats the kill
# because a wrapper launchd started can take over the lock from the one killed.
stop_app() {
    for _ in $(seq 1 30); do
        pgrep -f "$RUN_WRAPPER" >/dev/null || pgrep -f "$NODE" >/dev/null || return 0
        pkill -f "$RUN_WRAPPER" || true
        pkill -f "$NODE" || true
        sleep 1
    done
    fail "the app did not stop"
}

# launchd can briefly refuse a label it is still tearing down after a bootout.
load_agent() {
    local error=""
    for _ in $(seq 1 10); do
        error="$(launchctl bootstrap "gui/$(id -u)" "$PLIST" 2>&1)" && return 0
        sleep 1
    done
    fail "could not load the Launch-at-Login agent: $error"
}

# `open` has failed with LaunchServices error -600 (no such process) once in CI,
# right after the previous instance was stopped, when LaunchServices can still
# be tracking it. It could also mean a duplicate launch exited before taking
# the link, which would be a lost link, so every repeat is logged where a
# reader of the CI log will see it (#5956). Any other error fails at once.
click_link() {
    local attempt error=""
    for attempt in 1 2 3 4 5; do
        error="$(open "$1" 2>&1)" && return 0
        [[ "$error" == *"-600"* ]] || break
        echo "note - open failed with -600 on attempt $attempt, repeating the click" >&2
        sleep 1
    done
    fail "open could not deliver $1: $error"
}

wait_for_status_item_count_above() {
    # A first launch of a debug build on a busy runner can take a while.
    for _ in $(seq 1 60); do
        [[ "$("$OUT/status-item-count")" -gt "$1" ]] && return 0
        sleep 1
    done
    return 1
}

# The item that appeared was Freenet's: it goes when Freenet goes. Without this
# anything else adding a status item on the runner would satisfy the check.
wait_for_status_item_count_back_to() {
    local count
    for _ in $(seq 1 15); do
        # An empty count would compare as zero, so a failed helper must not pass.
        count="$("$OUT/status-item-count")" || return 1
        [[ -n "$count" && "$count" -le "$1" ]] && return 0
        sleep 1
    done
    return 1
}

# The icon checks below only mean anything on an OS with the bug (#6093). On
# macOS 15 a broken bundle shows the icon as well.
sw_vers
[[ "$(sw_vers -productVersion | cut -d. -f1)" -ge 26 ]] \
    || fail "this must run on macOS 26 or later, or the icon checks prove nothing"
swiftc -O "$REPO/scripts/macos-status-item-count.swift" -o "$OUT/status-item-count"
status_items_before="$("$OUT/status-item-count")" || fail "could not count the status items"

AGENT="gui/$(id -u)/org.freenet.Freenet"
PLIST="$HOME/Library/LaunchAgents/org.freenet.Freenet.plist"
rm -f "$PLIST"

agent_starts_the_binary() {
    grep -qF "$APP/Contents/MacOS/freenet-bin" "$PLIST" 2>/dev/null \
        && grep -qF run-wrapper "$PLIST"
}

# 2b. A fresh install: can the app start at all here? Launch it directly (no
# link) first, so a failure below can be told apart: "the app cannot start in
# this environment" vs "the link was not delivered".
open -a "$APP" || fail "open -a could not launch the app"
started=false
for _ in $(seq 1 30); do
    if pgrep -f "$RUN_WRAPPER" >/dev/null; then started=true; break; fi
    sleep 1
done
if ! $started; then
    echo "--- the app did not start via open -a; running its executable directly ---" >&2
    ( DATA_DIR="$OUT/data" CONFIG_DIR="$OUT/config" "$APP/Contents/MacOS/freenet-bin" \
        > "$OUT/direct.log" 2>&1 & echo $! > "$OUT/direct.pid" )
    sleep 15
    head -c 4000 "$OUT/direct.log" >&2 || true
    kill "$(cat "$OUT/direct.pid")" 2>/dev/null || true
    codesign -dv --verbose=2 "$APP/Contents/MacOS/freenet-bin" >&2 2>&1 || true
    spctl -a -vv "$APP" >&2 2>&1 || true
    fail "Freenet.app does not start in this environment"
fi
echo "ok - Freenet.app starts via LaunchServices"

# 2c. The menu bar icon is really displayed. Started this way, macOS 26 hides
# the item of an app whose CFBundleExecutable execs the real binary, and the
# app has no way to tell (#6093).
wait_for_status_item_count_above "$status_items_before" \
    || fail "the menu bar icon is not displayed (before: $status_items_before)"
echo "ok - the menu bar icon is displayed"
agent_starts_the_binary || fail "the first launch did not register a Launch-at-Login agent"
launchctl print "$AGENT" >/dev/null 2>&1 || fail "launchd did not load the new Launch-at-Login agent"
echo "ok - the first launch registers a Launch-at-Login agent"
stop_app
wait_for_status_item_count_back_to "$status_items_before" \
    || fail "the status item outlived the app, so 2c did not observe Freenet's"
echo "ok - the status item was Freenet's"
launchctl bootout "$AGENT" >/dev/null 2>&1 || true

# 2d. A Mac updated from before #6093 whose relaunch failed: nothing has
# repaired its LaunchAgent, which runs the bundle's script, so its next login
# looks like this. Freenet must start, show its icon, and repair the agent
# without booting itself out.
cat > "$PLIST" <<XML
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>org.freenet.Freenet</string>
<key>ProgramArguments</key><array><string>$APP/Contents/MacOS/Freenet</string></array>
<key>RunAtLoad</key><true/>
<key>KeepAlive</key><false/>
<key>ProcessType</key><string>Interactive</string>
</dict></plist>
XML
load_agent
wait_for_status_item_count_above "$status_items_before" \
    || fail "the menu bar icon is not displayed when an old agent starts the app"
migrated=false
for _ in $(seq 1 15); do
    if agent_starts_the_binary; then
        migrated=true
        break
    fi
    sleep 1
done
$migrated || fail "the app left a Launch-at-Login agent naming the script"
wrapper_pid="$(pgrep -f "$RUN_WRAPPER" | sed -n 1p || true)"
[[ -n "$wrapper_pid" ]] || fail "repairing its Launch-at-Login agent ended the wrapper"
sleep 5
kill -0 "$wrapper_pid" 2>/dev/null || fail "repairing its Launch-at-Login agent killed the wrapper"
echo "ok - an old Launch-at-Login agent starts the app and is repaired"
stop_app
wait_for_status_item_count_back_to "$status_items_before" \
    || fail "the status item outlived the app, so it was not Freenet's"
launchctl bootout "$AGENT" >/dev/null 2>&1 || true

# 3. Clicking a link launches the app and the wrapper handles it. The dry run
# stops the handler opening a browser; it is set for apps LaunchServices
# starts in this session.
# (The session environment was set up before step 2b.)
mkdir -p "$LOG_DIR"
rm -f "$LOG_DIR"/freenet-wrapper.*.log

# Links handled by the running wrapper ("from LaunchServices") or by a
# duplicate launch that lost the single-instance lock ("in a duplicate
# launch"); both open the link.
handled_count() {
    cat "$LOG_DIR"/freenet-wrapper.*.log 2>/dev/null \
        | grep -c 'Handled a freenet:// link' || true
}

running_instance_count() {
    cat "$LOG_DIR"/freenet-wrapper.*.log 2>/dev/null \
        | grep -c 'Handled a freenet:// link from LaunchServices' || true
}

wait_for_count() {
    local want="$1"
    # The app may have to start, and the handler waits up to 30s for the node.
    for _ in $(seq 1 180); do
        if [[ "$(handled_count)" -ge "$want" ]]; then
            return 0
        fi
        sleep 1
    done
    return 1
}

click_link "freenet://$RIVER/?x=1#y"
wait_for_count 1 || fail "the launched app never handled the link"
# `opened` (not merely "not invalid"): the handler found the node the app
# started and it answered the /v1/version probe like Freenet.
grep -q 'outcome=opened' "$LOG_DIR"/freenet-wrapper.*.log \
    || fail "the link was not opened against the running node"
echo "ok - a link launches Freenet.app and is opened against its node"

# Let any duplicate launch exit after losing the lock, so the next link has
# only the settled app to go to.
for _ in $(seq 1 30); do
    [[ "$(pgrep -f "$RUN_WRAPPER" | wc -l | tr -d ' ')" -le 1 ]] && break
    sleep 1
done

# An all-'1' id is invalid on every platform. (Not a %2e%2e traversal: tao
# parses the link into a url::Url before the handler sees it, which already
# resolves dot segments, so that case is covered by the unit tests instead.)
click_link "freenet://11111111111111111111111111111111/"
wait_for_count 2 || fail "the running app never handled the second link"
# The app was already running and settled, so LaunchServices must have given
# the link to it, not to a duplicate launch.
[[ "$(running_instance_count)" -ge 2 ]] \
    || fail "the second link went to a duplicate launch, not the running app"
grep -q 'outcome=invalid-link' "$LOG_DIR"/freenet-wrapper.*.log \
    || fail "an invalid link was not refused"
echo "ok - a second link reaches the running instance, and a hostile one is refused"

# 4. The instance started at login is launchd's, not LaunchServices'. Links
# must reach that one too. Stop the app and load the agent repaired in 2d, as
# the next login will.
stop_app
wait_for_status_item_count_back_to "$status_items_before" \
    || fail "the status item outlived the app"
load_agent
# Nothing else can be running here, so the icon is launchd's wrapper's.
wait_for_status_item_count_above "$status_items_before" \
    || fail "the menu bar icon is not displayed when launchd starts the app"
pgrep -f 'Freenet.app/Contents/MacOS/freenet-bin service run-wrapper$' >/dev/null \
    || fail "the icon appeared but launchd's wrapper is not running"
echo "ok - the menu bar icon is displayed when launchd starts the app"
# The usual case: a link clicked some time after login.
click_link "freenet://$RIVER/"
wait_for_count 3 || fail "a link was not handled once launchd's wrapper had settled"
echo "ok - a link works once the instance launchd started has settled"
stop_app
wait_for_status_item_count_back_to "$status_items_before" \
    || fail "the status item outlived the app"
launchctl bootout "$AGENT" >/dev/null 2>&1 || true

load_agent
# Click at once, without waiting for the new wrapper to settle: the link must
# be handled whether LaunchServices already sees the launchd-started instance
# or launches a duplicate for it, and either copy may win the lock.
click_link "freenet://$RIVER/"
wait_for_count 4 || fail "the launchd-started instance never handled the link"
echo "ok - a link reaches the instance launchd started (as at login)"
launchctl bootout "$AGENT" >/dev/null 2>&1 || true
stop_app

# 5. The administrator password dialog (#5321). It appears only when
# /usr/local/bin needs root, so make that so whatever the runner image does.
sudo mkdir -p /usr/local/bin
sudo chown root:wheel /usr/local/bin
sudo chmod 755 /usr/local/bin
[[ ! -w /usr/local/bin ]] || fail "/usr/local/bin is still writable, so nothing would need a password"
STATE="$HOME/Library/Application Support/freenet"
UPDATER_LOG="$HOME/Library/Caches/Freenet/updater/updater.log"
PASSWORD_DIALOG='osascript.*with administrator privileges'
ASKED='CLI symlink setup: asking for an administrator password'
NOT_ASKED='CLI symlink setup: not asking for an administrator password'

wrapper_logged() {
    grep -qF "$1" "$LOG_DIR"/freenet-wrapper.*.log 2>/dev/null
}
wait_for() { # <seconds> <command...>
    local tries="$1"
    shift
    for _ in $(seq 1 "$tries"); do
        "$@" >/dev/null 2>&1 && return 0
        sleep 1
    done
    return 1
}
node_answers() {
    curl -fsS --max-time 5 -o /dev/null http://127.0.0.1:7509/
}
no_dialog() {
    ! pgrep -f "$PASSWORD_DIALOG"
}
# A dialog left open would be blamed on the next launch, and links left behind
# would leave it nothing to ask about.
reset_cli_setup() {
    pkill -f "$PASSWORD_DIALOG" 2>/dev/null || true
    wait_for 10 no_dialog || fail "could not close the password dialog"
    sudo rm -f /usr/local/bin/freenet /usr/local/bin/fdev
}

# 5a. A new install asks, which shows that 5b can observe it. The node must not
# wait for the answer.
reset_cli_setup
rm -f "$STATE/.first-run-complete" "$STATE/.cli-symlinks-setup-attempted" "$UPDATER_LOG" \
    "$LOG_DIR"/freenet-wrapper.*.log
click_link "$APP"
wait_for 60 wrapper_logged "$ASKED" || fail "a new install did not offer to put freenet on PATH"
wait_for 120 node_answers || fail "the node did not start after asking for a password"
# The log line comes just before the dialog, so on its own it does not show that
# the dialog was still open here. Whether it stays open is up to the runner.
if no_dialog >/dev/null; then
    echo "note - this runner closed the password dialog by itself, so nothing showed that the node starts while it is open" >&2
    echo "ok - a new install asks for an administrator password, and its node starts"
else
    echo "ok - a new install asks for an administrator password, and its node starts with the dialog open"
fi
stop_app

# 5b. Replace the running app with the updater script the node uses, unchanged
# since the first release that could show the dialog, so this is what an update
# from any of them does. Two passes, each leaving only one sign that this is not
# a new install: onboarding has finished (the updater logs elsewhere), or the
# updater's log exists (the dashboard never opened).
for onboarded in true false; do
    mkdir -p "$STATE" "$(dirname "$UPDATER_LOG")"
    touch "$STATE/.cli-symlinks-setup-attempted"
    click_link "$APP"
    # The wrapper can wait 60s for the network before it starts the node.
    wait_for 120 pgrep -f "$NODE" || fail "the app to be updated did not start"

    # As left by a release from before the dialog existed.
    reset_cli_setup
    rm -f "$STATE/.cli-symlinks-setup-attempted" "$UPDATER_LOG" "$LOG_DIR"/freenet-wrapper.*.log
    log="$UPDATER_LOG"
    if $onboarded; then log="$OUT/updater.log"; fi
    staged="$HOME/Applications/.Freenet.app.staging.$$"
    ditto "$OUT/Freenet.app" "$staged"
    /bin/bash "$REPO/crates/core/scripts/macos-bundle-updater.sh" "$APP" "$staged" "$log" &
    updater=$!
    wait_for 30 grep -q 'Updater started' "$log" || fail "the updater did not start"
    # Not stop_app: its repeated kills could hit the relaunched app.
    pkill -f "$RUN_WRAPPER" || true
    pkill -f "$NODE" || true
    if $onboarded; then
        touch "$STATE/.first-run-complete"
    else
        rm -f "$STATE/.first-run-complete"
    fi
    updater_exit=0
    wait "$updater" || updater_exit=$?
    if [[ "$updater_exit" -eq 4 ]] && grep -q -- '-600' "$log"; then
        # Swapped, but `open` hit the error click_link retries.
        echo "note - the updater's open failed with -600, reopening the app" >&2
        click_link "$APP"
    elif [[ "$updater_exit" -ne 0 ]]; then
        cat "$log" >&2
        fail "the updater failed with exit code $updater_exit"
    fi

    wait_for 60 wrapper_logged "$NOT_ASKED" \
        || fail "the updated app did not decide against the password dialog (onboarded=$onboarded)"
    # Reopened exactly as a double-click would, so only the state on disk can
    # have made the difference.
    pgrep -f 'Freenet.app/Contents/MacOS/freenet-bin$' >/dev/null \
        || fail "the updated app was not started through LaunchServices"
    wait_for 120 node_answers \
        || fail "the updated app did not start its node (onboarded=$onboarded)"
    if wrapper_logged "$ASKED" || pgrep -fl "$PASSWORD_DIALOG" >&2; then
        fail "the updated app asked for an administrator password (onboarded=$onboarded)"
    fi
    stop_app
done
echo "ok - an app reopened by the updater starts its node and never asks for a password"

# 6. The service commands act on the app. They used to know only the agent the
# old install.sh registers: they found nothing, reported success, and left the
# app and its node running.
sudo ln -sf "$APP/Contents/MacOS/freenet-bin" /usr/local/bin/freenet
CLI_OUT="$OUT/cli.log"
cli() { # through the link in /usr/local/bin, as in a user's Terminal
    DATA_DIR="$OUT/data" CONFIG_DIR="$OUT/config" /usr/local/bin/freenet "$@" 2>&1 | tee "$CLI_OUT"
}
said() {
    grep -qF -- "$1" "$CLI_OUT"
}
nothing_running() {
    ! pgrep -f "$RUN_WRAPPER" && ! pgrep -f "$NODE"
}
start_from_finder() {
    click_link "$APP"
    wait_for 120 node_answers || fail "the app did not start its node"
}

# 6a. Opened from Finder: not a launchd job of ours.
start_from_finder
cli service status || fail "status says the running app is not running"
said 'Freenet.app is running' || fail "status does not mention the app"
if sudo -H /usr/local/bin/freenet service stop 2>&1 | tee "$CLI_OUT"; then
    fail "service stop ran as root, which does not see this user's app"
fi
said 'without sudo' || fail "service stop did not refuse root"
cli service stop || fail "service stop failed"
nothing_running || fail "service stop reported success and left Freenet running"
sleep 3
nothing_running || fail "Freenet came back after service stop"
if cli service status; then fail "status says the stopped app is running"; fi
echo "ok - service stop ends an app opened from Finder"

# 6a1. Start opens the app again, and restart replaces it.
wrapper_pids() { pgrep -f "$RUN_WRAPPER" | xargs || true; }
cli service start || fail "service start failed"
wait_for 120 node_answers || fail "the app did not start its node after service start"
old_wrapper="$(wrapper_pids)"
[[ "$old_wrapper" =~ ^[0-9]+$ ]] || fail "after service start not exactly one app runs: '$old_wrapper'"
cli service restart || fail "service restart failed"
wait_for 120 node_answers || fail "the app did not start its node after service restart"
new_wrapper="$(wrapper_pids)"
[[ "$new_wrapper" =~ ^[0-9]+$ ]] || fail "after service restart not exactly one app runs: '$new_wrapper'"
[[ "$new_wrapper" != "$old_wrapper" ]] || fail "service restart left the old app running"
cli service status || fail "status says the restarted app is not running"
cli service stop || fail "service stop failed after a restart"
nothing_running || fail "service stop left the restarted app running"
echo "ok - service start and restart act on the app"

# 6a2. While the real updater waits to replace the app and reopen it, stop and
# start do nothing and say so. Afterwards they work again.
start_from_finder
staged="$HOME/Applications/.Freenet.app.staging.$$"
ditto "$OUT/Freenet.app" "$staged"
/bin/bash "$REPO/crates/core/scripts/macos-bundle-updater.sh" "$APP" "$staged" "$OUT/updater-stop.log" &
updater=$!
wait_for 30 grep -q 'Updater started' "$OUT/updater-stop.log" || fail "the updater did not start"
if cli service stop; then fail "service stop reported success during an update"; fi
said 'Try again in a minute' || fail "service stop did not say that an update is being installed"
node_answers || fail "service stop stopped the node during an update"
if cli service start; then fail "service start reported success during an update"; fi
said 'Try again in a minute' || fail "service start did not say that an update is being installed"
pkill -f "$RUN_WRAPPER" # as the app does for a real update
wait "$updater" || true # its open can fail with -600, as above
grep -q 'Launching new bundle' "$OUT/updater-stop.log" || fail "the update did not finish"
start_from_finder
cli service stop || fail "service stop failed after an update"
nothing_running || fail "service stop left the updated app running"
echo "ok - service stop and start refuse during an update"

# 6b. Started by launchd at login.
[[ -f "$PLIST" ]] || fail "there is no Launch-at-Login agent to test"
load_agent
wait_for 120 node_answers || fail "launchd's app did not start its node"
cli service stop || fail "service stop failed for launchd's app"
nothing_running || fail "service stop left launchd's app running"
if launchctl print "$AGENT" >/dev/null 2>&1; then fail "service stop left the agent loaded"; fi
echo "ok - service stop ends an app started at login"

# 6c. Disable takes the running node off the network now, and enable undoes it.
start_from_finder
cli service disable || fail "service disable failed"
said 'the node is now idle' || fail "service disable did not restart the app"
if node_answers; then fail "the node still answers after service disable"; fi
wait_for 120 pgrep -f "$NODE" || fail "the app did not come back with an idle node"
sleep 5
if node_answers; then fail "the disabled node serves"; fi
cli service enable || fail "service enable failed"
wait_for 120 node_answers || fail "the node did not come back after service enable"
echo "ok - service disable and enable act on the running app"

# Doctor restarts the app. Installing the install.sh agent, as it does without
# the app, would add a second Freenet at every login.
cli service doctor || fail "service doctor failed"
said 'Freenet.app has been restarted' || fail "service doctor did not restart the app"
wait_for 120 node_answers || fail "the node did not come back after service doctor"
[[ ! -e "$HOME/Library/LaunchAgents/org.freenet.node.plist" ]] \
    || fail "service doctor added a second Freenet"
echo "ok - service doctor restarts the app"

# 6d. Quit in the menu bar menu leaves nothing behind. This needs the runner to
# allow osascript to control other apps, so not reaching the menu is only noted.
cat > "$OUT/quit.applescript" <<'APPLESCRIPT'
on run argv
    tell application "System Events"
        set freenet to first process whose unix id is ((item 1 of argv) as integer)
        repeat with bar in menu bars of freenet
            repeat with barItem in menu bar items of bar
                click barItem
                delay 1
                if exists menu item "Quit" of menu 1 of barItem then
                    click menu item "Quit" of menu 1 of barItem
                    return "clicked"
                end if
            end repeat
        end repeat
    end tell
    error "no Quit item"
end run
APPLESCRIPT
wrapper_pid="$(pgrep -f "$RUN_WRAPPER" | sed -n 1p)"
osascript "$OUT/quit.applescript" "$wrapper_pid" > "$OUT/quit.log" 2>&1 &
quit_script=$!
if wait_for 60 nothing_running; then
    echo "ok - Quit in the menu bar menu leaves no Freenet process"
elif grep -q clicked "$OUT/quit.log"; then
    fail "Quit in the menu bar menu left Freenet running"
else
    echo "note - could not click Quit on this runner, so it was not checked: $(cat "$OUT/quit.log")" >&2
fi
kill "$quit_script" 2>/dev/null || true
stop_app

cp "$PLIST" "$OUT/agent.plist" # 6e and 6f remove it

# 6e. A node someone started by hand is not killed, but nothing claims success
# and its data stays.
DATA_DIR="$OUT/data" CONFIG_DIR="$OUT/config" FREENET_TELEMETRY_ENABLED=false \
    "$BIN" network > "$OUT/by-hand.log" 2>&1 &
by_hand=$!
wait_for 120 node_answers || fail "the node started by hand did not start"
if cli service uninstall --purge; then fail "uninstall --purge succeeded with a node running"; fi
said "kill $by_hand" || fail "uninstall did not name the running node"
kill -0 "$by_hand" || fail "uninstall killed a node it did not start"
[[ -d "$LOG_DIR" ]] || fail "uninstall --purge deleted directories of a running node"
kill "$by_hand"
wait "$by_hand" || true
# With its own port `stop` leaves it alone, so only the check just before
# deleting protects the directories it shares. It gets a copy of the config, as
# a node saves the port it is given and the app would then use it too.
cp -R "$OUT/config" "$OUT/own-port-config"
DATA_DIR="$OUT/data" CONFIG_DIR="$OUT/own-port-config" FREENET_TELEMETRY_ENABLED=false \
    "$BIN" network --ws-api-port 7611 > "$OUT/own-port.log" 2>&1 &
by_hand=$!
wait_for 120 curl -fsS --max-time 5 -o /dev/null http://127.0.0.1:7611/ \
    || fail "the node with its own port did not start"
if cli service uninstall --purge; then fail "uninstall --purge deleted data under a separate node"; fi
said 'data was not removed' || fail "uninstall did not say that the data was kept"
# Under sudo the script would look for root's processes, with the user's HOME.
if sudo HOME="$HOME" FREENET_ALLOW_ROOT=1 sh "$REPO/scripts/uninstall.sh" --purge 2>&1 | tee "$CLI_OUT"; then
    fail "uninstall.sh --purge ran as root under a separate node"
fi
said 'without sudo' || fail "uninstall.sh did not refuse root"
kill -0 "$by_hand" || fail "uninstall killed a separate node"
[[ -d "$LOG_DIR" ]] || fail "uninstall --purge deleted directories of a separate node"
kill "$by_hand"
wait "$by_hand" || true
echo "ok - uninstall --purge refuses while a node started by hand runs"

# 6f. Uninstalling a running app.
cp "$OUT/agent.plist" "$PLIST"
start_from_finder
cli service uninstall --keep-data || fail "service uninstall failed"
nothing_running || fail "service uninstall reported success and left Freenet running"
[[ ! -e "$PLIST" ]] || fail "service uninstall left the Launch-at-Login agent"
start_from_finder
mkdir -p "$HOME/.local/bin"
ln -sfn "$APP/Contents/MacOS/freenet-bin" "$HOME/.local/bin/freenet" # made by hand
cli uninstall --keep-data || fail "freenet uninstall failed"
[[ ! -L "$HOME/.local/bin/freenet" ]] || fail "freenet uninstall left a link into the app"
nothing_running || fail "freenet uninstall left Freenet running"
said "sudo rm '/usr/local/bin/freenet'" || fail "freenet uninstall did not say how to remove root's link"
said "Move $APP to the Trash" || fail "freenet uninstall did not mention the app"
echo "ok - uninstall ends the app and lists what is left to do"
# The default data directory. This app keeps its data in $OUT instead, so put
# something there to see it go.
SUPPORT_DIR="$HOME/Library/Application Support/The-Freenet-Project-Inc.Freenet"
start_from_finder
mkdir -p "$SUPPORT_DIR"
touch "$SUPPORT_DIR/e2e"
[[ -d "$LOG_DIR" ]] || fail "the app wrote no logs"
cli service uninstall --purge || fail "service uninstall --purge failed"
nothing_running || fail "service uninstall --purge left Freenet running"
[[ ! -e "$SUPPORT_DIR" ]] || fail "service uninstall --purge kept the data"
[[ ! -e "$LOG_DIR" ]] || fail "service uninstall --purge kept the logs"
echo "ok - uninstall --purge ends the app and deletes its data"

# 6g. The standalone script, with this system's sh, ps, awk and launchctl.
cp "$OUT/agent.plist" "$PLIST"
start_from_finder
sh "$REPO/scripts/uninstall.sh" --keep-data 2>&1 | tee "$CLI_OUT" || fail "uninstall.sh failed"
nothing_running || fail "uninstall.sh left Freenet running"
[[ ! -e "$PLIST" ]] || fail "uninstall.sh left the Launch-at-Login agent"
said "sudo rm '/usr/local/bin/freenet'" || fail "uninstall.sh did not say how to remove root's link"
sudo rm '/usr/local/bin/freenet'
echo "ok - uninstall.sh ends the app"

# 6h. The script and the old install.sh agent, whose node is still shutting down
# when bootout returns.
DATA_DIR="$OUT/data" CONFIG_DIR="$OUT/config" "$BIN" service install || fail "service install failed"
DATA_DIR="$OUT/data" CONFIG_DIR="$OUT/config" "$BIN" service start || fail "service start failed"
wait_for 120 node_answers || fail "the install.sh agent did not start its node"
cli_bin() { DATA_DIR="$OUT/data" CONFIG_DIR="$OUT/config" "$BIN" "$@" 2>&1 | tee "$CLI_OUT"; }
OLD_AGENT=org.freenet.node
# The agent is unloaded, and neither its node nor the script that restarts the
# node after 10 seconds is there, also not a little later.
agent_gone() { # <what was done>
    if launchctl print "gui/$(id -u)/$OLD_AGENT" >/dev/null 2>&1; then fail "$1 left the install.sh agent loaded"; fi
    for _ in $(seq 1 13); do
        if pgrep -fl "$BIN network|freenet-service-wrapper\.sh"; then fail "$1 left Freenet running, or it came back"; fi
        sleep 1
    done
    if node_answers; then fail "after $1 something still answers on port 7509"; fi
}
cli_bin service restart || fail "service restart failed on the install.sh agent"
wait_for 120 node_answers || fail "the install.sh agent did not restart its node"
# An agent that exited cleanly stays loaded, and start must run it again.
launchctl stop "$OLD_AGENT" || fail "launchctl stop failed on the install.sh agent"
agent_stopped() { ! pgrep -f "$BIN network|freenet-service-wrapper\.sh" >/dev/null; }
wait_for 60 agent_stopped || fail "the install.sh agent did not stop"
launchctl print "gui/$(id -u)/$OLD_AGENT" >/dev/null 2>&1 || fail "launchctl stop unloaded the install.sh agent"
if cli_bin service status; then fail "status says a loaded but stopped agent is running"; fi
said 'loaded but stopped' || fail "status does not say that the agent is loaded but stopped"
cli_bin service start || fail "service start failed on a loaded but stopped agent"
wait_for 120 node_answers || fail "service start did not start a loaded but stopped agent"
# It leaves a running node alone.
old_node="$(pgrep -f "$BIN network" | xargs)"
cli_bin service start || fail "service start failed on a running agent"
said 'http://127.0.0.1:7509/' || fail "service start did not name the dashboard"
sleep 5
[[ "$(pgrep -f "$BIN network" | xargs || true)" == "$old_node" ]] \
    || fail "service start replaced the running node ($old_node)"
echo "ok - service start runs a loaded but stopped agent and leaves a running one alone"
# Right after a stop the agent still has its old process, which must not pass for
# a running node.
launchctl stop "$OLD_AGENT" || fail "launchctl stop failed on the restarted install.sh agent"
launchctl print "gui/$(id -u)/$OLD_AGENT" | grep -E '^[[:space:]]*(state|pid) = ' || true
cli_bin service start || fail "service start failed while the agent was shutting down"
new_node_answers() {
    local node
    node="$(pgrep -f "$BIN network" | xargs)"
    [[ -n "$node" && "$node" != "$old_node" ]] && node_answers
}
wait_for 120 new_node_answers || fail "service start did not start an agent that was shutting down"
echo "ok - service start waits for an agent that is shutting down"
# Running install.sh again restarts the loaded agent, so its node is a new process.
old_node="$(pgrep -f "$BIN network" | xargs)"
FREENET_INSTALL_SH_LIB=1 sh -c '. "$1"; os=macos; restart_loaded_macos_agent "$2"' \
    _ "$REPO/scripts/install.sh" "$BIN" 2>&1 | tee "$CLI_OUT" || fail "install.sh found no loaded agent"
said 'Service restarted!' || fail "install.sh did not restart the loaded agent"
wait_for 120 node_answers || fail "the agent's node did not come back after install.sh restarted it"
new_node="$(pgrep -f "$BIN network" | xargs)"
[[ -n "$new_node" && "$new_node" != "$old_node" ]] || fail "install.sh left the old node ($old_node) running"
echo "ok - install.sh restarts a loaded agent"
cli_bin service status || fail "status says the install.sh agent is not running"
cli_bin service disable || fail "service disable failed on the install.sh agent"
said 'the node is now idle' || fail "service disable did not restart the install.sh agent"
wait_for 60 pgrep -f "$BIN network" || fail "the install.sh agent did not come back with an idle node"
idle_node="$(pgrep -f "$BIN network" | xargs)"
cli_bin service start || fail "service start failed on the disabled install.sh agent"
said 'the node is disabled' || fail "service start does not say that the node is disabled"
if said 7509; then fail "service start names the dashboard of a disabled node"; fi
for _ in $(seq 1 30); do # longer than a node takes to open its port
    if node_answers; then fail "the install.sh agent's node serves after service disable"; fi
    sleep 2
done
[[ "$(pgrep -f "$BIN network" | xargs || true)" == "$idle_node" ]] \
    || fail "the install.sh agent did not keep its idle node ($idle_node) running"
cli_bin service status || fail "status says the disabled install.sh agent is not running"
said DISABLED || fail "status does not say that the node is disabled"
cli_bin service enable || fail "service enable failed on the install.sh agent"
wait_for 120 node_answers || fail "the install.sh agent's node did not come back after service enable"
cli_bin service stop || fail "service stop failed on the install.sh agent"
agent_gone "service stop"
if cli_bin service status; then fail "status says the stopped install.sh agent is running"; fi
# Doctor cannot stop a node someone started by hand, so it must not say that it
# restarted the service.
DATA_DIR="$OUT/data" CONFIG_DIR="$OUT/config" FREENET_TELEMETRY_ENABLED=false \
    "$BIN" network > "$OUT/by-hand-doctor.log" 2>&1 &
by_hand=$!
wait_for 120 node_answers || fail "the node started by hand did not start"
if cli_bin service doctor; then
    fail "service doctor succeeded without stopping Freenet"
fi
said "kill $by_hand" || fail "service doctor did not name the running node"
kill -0 "$by_hand" || fail "service doctor killed a node it did not start"
kill "$by_hand"
wait "$by_hand" || true
cli_bin service start || fail "service start failed after a stop"
wait_for 120 node_answers || fail "the install.sh agent did not start its node again"
cli_bin service uninstall --keep-data || fail "service uninstall failed on the install.sh agent"
agent_gone "service uninstall"
[[ ! -e "$HOME/Library/LaunchAgents/org.freenet.node.plist" ]] || fail "service uninstall left the install.sh agent"
[[ -d "$LOG_DIR" ]] || fail "service uninstall --keep-data deleted the logs"
cli_bin service install || fail "service install failed after an uninstall"
cli_bin service start || fail "service start failed after an uninstall and a new install"
wait_for 120 node_answers || fail "the install.sh agent did not start its node after a new install"
sh "$REPO/scripts/uninstall.sh" --purge || fail "uninstall.sh failed on the install.sh agent"
[[ ! -e "$LOG_DIR" ]] || fail "uninstall.sh --purge kept the logs"
if node_answers; then fail "uninstall.sh left the install.sh agent's node running"; fi
[[ ! -e "$HOME/Library/LaunchAgents/org.freenet.node.plist" ]] || fail "uninstall.sh left the old agent"
echo "ok - the service commands and uninstall.sh act on the install.sh agent"

# 7. A first launch from the disk image. Ejecting the image would break a
# Launch-at-Login agent or a link on PATH naming that copy, so it must leave both
# to the installed app, although it may complete the first-run onboarding.
wait_for 30 nothing_running || fail "Freenet still runs after uninstall.sh"
launchctl bootout "$AGENT" >/dev/null 2>&1 || true
rm -f "$PLIST" "$STATE/.first-run-complete" "$STATE/.cli-symlinks-setup-attempted" "$UPDATER_LOG"
mkdir -p "$OUT/dmg"
ditto "$OUT/Freenet.app" "$OUT/dmg/Freenet.app"
hdiutil_retry "$OUT" create -ov -volname Freenet -srcfolder "$OUT/dmg" -format UDZO "$OUT/Freenet.dmg" \
    || fail "could not create a disk image"
start_from_disk_image() {
    mkdir -p "$OUT/mnt"
    hdiutil_retry "$OUT" attach -nobrowse -readonly -mountpoint "$OUT/mnt" "$OUT/Freenet.dmg" \
        || fail "could not mount the disk image"
    # Otherwise hdiutil_retry could not clean up after a failed try.
    [[ -n "$(disks_attached_from "$OUT")" ]] \
        || fail "the mounted disk image was not found in: $(hdiutil info)"
    DATA_DIR="$OUT/data" CONFIG_DIR="$OUT/config" FREENET_TELEMETRY_ENABLED=false \
        "$OUT/mnt/Freenet.app/Contents/MacOS/freenet-bin" > "$OUT/from-dmg.log" 2>&1 &
    wait_for 120 node_answers || fail "the app on the disk image did not start its node"
}
stop_and_eject() {
    stop_app
    hdiutil_retry "$OUT" detach -force "$OUT/mnt" || fail "could not eject the disk image"
}
start_from_disk_image
wait_for 60 wrapper_logged 'Launch at Login left unchanged' \
    || fail "the app did not notice that it runs from its disk image"
wait_for 30 wrapper_logged 'CLI symlink setup skipped' \
    || fail "the app on the disk image did not skip the links on PATH"
if wrapper_logged "$ASKED"; then fail "the app on the disk image asked to put itself on PATH"; fi
[[ ! -e "$PLIST" ]] || fail "the app on the disk image registered itself for Launch at Login"
stop_and_eject
touch "$STATE/.first-run-complete" # written only if the node started within 30s
start_from_finder
wait_for 30 agent_starts_the_binary \
    || fail "the installed app did not register for Launch at Login after a launch from the disk image"
stop_app
# A disk image opened later, such as a new version, leaves that agent alone.
start_from_disk_image
agent_starts_the_binary || fail "the app on the disk image replaced the installed app's agent"
stop_and_eject
echo "ok - the app on its disk image leaves Launch at Login to the installed app"

echo "All macOS app checks passed."
