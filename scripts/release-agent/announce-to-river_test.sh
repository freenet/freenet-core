#!/usr/bin/env bash
# shellcheck disable=SC2034,SC2317,SC2329
# ^ SC2034: FREENET_NODE_URL / NODE_WAIT_* / LOG_FILE are read by the functions
#   extracted from announce-to-river.sh via `eval`; shellcheck cannot see
#   into the eval and would otherwise flag them all as unused.
#   SC2317: the stub functions (read_room_messages, post_message, curl) are
#   invoked indirectly from those eval'd functions, so shellcheck wrongly
#   reports their bodies as unreachable.
#
# Regression test for announce-to-river.sh (issues #4208 and the
# v0.2.74/v0.2.75 lost-announcement race).
#
# Covers the functions the fixes touch:
#   - wait_for_room(): the bounded readiness poll that gates the post on the
#     room actually being READABLE (a riverctl room GET succeeding), not just
#     on the WS port answering. The earlier wait_for_node() port probe passed
#     while the old node was being torn down for the gateway self-update, so
#     riverctl's room GET hit a mid-teardown node and failed "room not found"
#     — the silent drop that lost v0.2.74 and v0.2.75. wait_for_room() rides
#     out that window by retrying the real read.
#   - log(): now writes a persistent log file only when LOG_FILE is set
#     (the old unconditional /var/log default emitted "Permission denied"
#     on every call because the announce user cannot write there).
#   - post_message(): signs with the owner key via --signing-key-file.
#
# All functions are extracted verbatim from announce-to-river.sh and eval'd
# here, so the test exercises the real implementation and cannot drift from
# it. read_room_state is stubbed and NODE_WAIT_INTERVAL=0 keeps it instant.
#
# Run manually with: bash scripts/release-agent/announce-to-river_test.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ANNOUNCE_SH="$SCRIPT_DIR/announce-to-river.sh"

if [[ ! -f "$ANNOUNCE_SH" ]]; then
    echo "FAIL: $ANNOUNCE_SH not found" >&2
    exit 1
fi

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

# Pull the two functions verbatim so the test runs the real code, not a
# copy that could drift. Mirrors scripts/release_state_restore_test.sh.
eval "$(awk '/^log\(\) \{/,/^}/' "$ANNOUNCE_SH")"
eval "$(awk '/^node_version\(\) \{/,/^}/' "$ANNOUNCE_SH")"
eval "$(awk '/^wait_for_room\(\) \{/,/^}/' "$ANNOUNCE_SH")"
eval "$(awk '/^parse_args\(\) \{/,/^}/' "$ANNOUNCE_SH")"

# Default: no target version plumbed, so the streak-fallback tests below run
# the fallback path. The version-aware section sets it explicitly.
ANNOUNCE_TARGET_VERSION=""

FAILURES=0
check() {
    # check <description> <actual> <expected>
    if [[ "$2" == "$3" ]]; then
        echo "ok   - $1"
    else
        echo "FAIL - $1 (got '$2', expected '$3')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

# ── LOG_FILE default ─────────────────────────────────────────────────

# The #4208 logging fix: with nothing in the environment, LOG_FILE must
# default to empty — the old default was an unwritable /var/log path.
# The default-assignment line is extracted and eval'd verbatim, so
# reverting it to a /var/log path fails this assertion.
unset LOG_FILE
eval "$(grep -E '^LOG_FILE=' "$ANNOUNCE_SH")"
check "LOG_FILE defaults to empty when unset" "$LOG_FILE" ""

# ── log() ────────────────────────────────────────────────────────────

# Empty LOG_FILE: log() must skip the file write entirely. The pre-fix
# code wrote unconditionally; with no file configured that write fails
# and bash prints a redirection diagnostic — the exact "Permission
# denied" spam issue #4208 reports. Assert log()'s stderr carries only
# the intended message line, no such diagnostic. (Removing the
# `[[ -n "$LOG_FILE" ]]` guard makes this assertion fail.)
LOG_FILE=""
log_stderr=$(log "hello" 2>&1)
check "log() with empty LOG_FILE emits no redirection error" \
    "$(printf '%s\n' "$log_stderr" | grep -cE 'No such file|Permission denied|ambiguous redirect' || true)" "0"

# LOG_FILE set: each call is appended.
LOG_FILE="$TMP/river.log"
log "first" 2>/dev/null
log "second" 2>/dev/null
check "log() appends every call to a set LOG_FILE" \
    "$(grep -c . "$LOG_FILE")" "2"
check "log() writes the message text" \
    "$(grep -c 'second' "$LOG_FILE")" "1"

# Unwritable LOG_FILE: log() is best-effort and must not abort the caller.
LOG_FILE="$TMP/no-such-dir/river.log"
rc=0
log "ignored" 2>/dev/null || rc=$?
check "log() survives an unwritable LOG_FILE" "$rc" "0"

# ── wait_for_room() ──────────────────────────────────────────────────
#
# The lost-announcement fix. The probe now gates on a real room READ
# (read_room_state, a riverctl GET) succeeding rather than on a WS-port
# answer, so it can't be fooled by the old node still answering the port
# while it is being torn down for the gateway self-update. The crucial
# difference from the old wait_for_node(): a node that is up at the port
# layer but whose room GET fails counts as NOT ready, so the poll keeps
# waiting through the restart instead of declaring success and letting the
# post hit a mid-teardown node (the v0.2.74/v0.2.75 silent drop).

FREENET_NODE_URL="http://stub/"
NODE_WAIT_INTERVAL=0
LOG_FILE=""

# read_room_state stub: fails for the first READ_FAIL_COUNT calls (room not
# yet retrievable — node restarting / mid-teardown), then succeeds. This
# stands in for the real riverctl `message list` GET. Stubbing the probe
# function directly keeps the test independent of riverctl/cargo while still
# exercising the genuine wait_for_room() loop body.
READ_CALLS=0
READ_FAIL_COUNT=0
read_room_state() {
    READ_CALLS=$((READ_CALLS + 1))
    (( READ_CALLS > READ_FAIL_COUNT ))
}

# ══════════════════════════════════════════════════════════════════════
# Streak-fallback path (ANNOUNCE_TARGET_VERSION empty): the read-streak
# heuristic used only when the target version was NOT plumbed through (a
# legacy release-agent). It NARROWS the #4496 race but does not fully close
# it; the version-aware section further below is the deterministic fix.
# ══════════════════════════════════════════════════════════════════════
ANNOUNCE_TARGET_VERSION=""

# Room continuously readable: wait_for_room() must observe READ_STABLE_COUNT
# consecutive successes before returning (the streak heuristic), so with a
# clean node it probes exactly READ_STABLE_COUNT times.
READ_STABLE_COUNT=3
NODE_WAIT_ATTEMPTS=60
READ_CALLS=0
READ_FAIL_COUNT=0
rc=0
wait_for_room 2>/dev/null || rc=$?
check "wait_for_room() succeeds when the room is continuously readable" "$rc" "0"
check "wait_for_room() requires READ_STABLE_COUNT consecutive readable probes" "$READ_CALLS" "3"

# Room unreadable then readable: the poll bridges the restart window. This is
# the case the old port-only probe got wrong — the read fails while the node
# is mid-teardown, and only succeeds once the restarted node has the room.
# With READ_STABLE_COUNT=3 and 3 leading failures it needs 3 fails + 3
# successes = 6 probes.
READ_STABLE_COUNT=3
NODE_WAIT_ATTEMPTS=60
READ_CALLS=0
READ_FAIL_COUNT=3
rc=0
wait_for_room 2>/dev/null || rc=$?
check "wait_for_room() succeeds once the room becomes stably readable" "$rc" "0"
check "wait_for_room() keeps probing across the down-window" "$READ_CALLS" "6"

# ── #4496: early success against the OLD node must NOT satisfy the gate ──
#
# The residual race: release-announce and the gateway self-update fire on the
# same event with no ordering. A lone successful read can be served by the OLD
# node moments before the update stops the service. wait_for_room() must NOT
# proceed on that transient success — the mid-teardown failure that follows
# has to reset the streak so the post lands against the RESTARTED node.
#
# Stub the exact interleaving: success (old node) → 2 failures (teardown /
# restart) → sustained successes (restarted node). A first-success gate
# (pre-#4496) would return after probe 1 (READ_CALLS=1) and drop into the
# teardown window. The sustained gate must ride through: 1 (old) + 2 (down)
# + 3 (restarted streak) = 6 probes, and crucially MORE than 1.
READ_STABLE_COUNT=3
NODE_WAIT_ATTEMPTS=60
# Custom stub: readable on probe 1, unreadable on 2-3, readable thereafter.
read_room_state() {
    READ_CALLS=$((READ_CALLS + 1))
    if (( READ_CALLS == 1 )); then return 0; fi          # old node still up
    if (( READ_CALLS <= 3 )); then return 1; fi          # teardown window
    return 0                                             # restarted node
}
READ_CALLS=0
rc=0
wait_for_room 2>/dev/null || rc=$?
check "wait_for_room() rides out a teardown that follows an early success (#4496)" "$rc" "0"
check "wait_for_room() does not return on the first (old-node) success (#4496)" \
    "$( (( READ_CALLS > 1 )) && echo yes || echo no )" "yes"
check "wait_for_room() resets its streak on the teardown failure (#4496)" "$READ_CALLS" "6"

# Restore the simple counting stub for the remaining cases.
read_room_state() {
    READ_CALLS=$((READ_CALLS + 1))
    (( READ_CALLS > READ_FAIL_COUNT ))
}

# Room never readable: the poll gives up after NODE_WAIT_ATTEMPTS.
READ_STABLE_COUNT=3
NODE_WAIT_ATTEMPTS=3
READ_CALLS=0
READ_FAIL_COUNT=9999
rc=0
wait_for_room 2>/dev/null || rc=$?
check "wait_for_room() fails when the room never becomes readable" "$rc" "1"
check "wait_for_room() honours NODE_WAIT_ATTEMPTS as the bound" "$READ_CALLS" "3"

# A room readable only intermittently (never a full streak) must never satisfy
# the gate — a flapping node is treated as not ready. Alternating pass/fail
# with READ_STABLE_COUNT=3 can never reach a streak of 3.
READ_STABLE_COUNT=3
NODE_WAIT_ATTEMPTS=10
READ_CALLS=0
read_room_state() {
    READ_CALLS=$((READ_CALLS + 1))
    (( READ_CALLS % 2 == 0 ))   # fail, pass, fail, pass, ...
}
rc=0
wait_for_room 2>/dev/null || rc=$?
check "wait_for_room() never proceeds on a flapping (never-sustained) node (fallback)" "$rc" "1"
# Restore the counting stub.
read_room_state() {
    READ_CALLS=$((READ_CALLS + 1))
    (( READ_CALLS > READ_FAIL_COUNT ))
}

# Clamp invariant: READ_STABLE_COUNT > NODE_WAIT_ATTEMPTS must NOT make the
# fallback gate unsatisfiable. Without the clamp the streak could never reach
# threshold and a perfectly healthy, continuously-readable node would be
# reported as never-ready. With the clamp the gate returns success.
READ_STABLE_COUNT=100
NODE_WAIT_ATTEMPTS=5
READ_CALLS=0
READ_FAIL_COUNT=0
rc=0
wait_for_room 2>/dev/null || rc=$?
check "wait_for_room() clamps READ_STABLE_COUNT to NODE_WAIT_ATTEMPTS (satisfiable)" "$rc" "0"
check "wait_for_room() returns at the clamped threshold, not the raw count" "$READ_CALLS" "5"

# ══════════════════════════════════════════════════════════════════════
# Version-aware path (ANNOUNCE_TARGET_VERSION set): the #4496 deterministic
# fix. Readiness == the running node reports the TARGET version AND the room
# is readable. The key property: an early read served by the OLD node — which
# still reports the OLD version because the gateway update swaps the binary
# only after stopping the service — MUST NOT satisfy the gate.
# ══════════════════════════════════════════════════════════════════════

TARGET="0.2.90"
OLD="0.2.89"

# NODE_VERSION_SEQ drives the node_version stub: one entry consumed per call.
# The index is kept in a FILE, not a variable, because wait_for_room() invokes
# node_version() via command substitution (`running="$(node_version)"`), which
# runs in a subshell — a variable increment would be lost, but a file write
# survives. read_room_state is stubbed per scenario.
NV_IDX_FILE="$TMP/nv_idx"
NODE_VERSION_SEQ=()
node_version() {
    local idx
    idx="$(cat "$NV_IDX_FILE" 2>/dev/null || echo 0)"
    printf '%s' "${NODE_VERSION_SEQ[$idx]:-}"
    echo $((idx + 1)) > "$NV_IDX_FILE"
}
# Helper: reset the version-sequence cursor before each scenario.
nv_reset() { echo 0 > "$NV_IDX_FILE"; }

# Scenario A — the exact #4496 interleaving. The room is READABLE the whole
# time (old node up, then restarted node up), but the version transitions
# OLD → OLD → TARGET. A version-blind gate (or the streak heuristic if the
# teardown never dropped the read) would post against the OLD node on probe 1.
# The version gate must reject probes 1-2 (old version) and only proceed on
# probe 3, when the node reports TARGET.
ANNOUNCE_TARGET_VERSION="$TARGET"
NODE_WAIT_ATTEMPTS=60
READ_CALLS=0
read_room_state() { READ_CALLS=$((READ_CALLS + 1)); return 0; }   # always readable
NODE_VERSION_SEQ=("$OLD" "$OLD" "$TARGET" "$TARGET")
nv_reset
rc=0
wait_for_room 2>/dev/null || rc=$?
# node_version is checked FIRST and short-circuits read_room_state, so on the
# OLD-version probes 1-2 the room read is never even attempted — the announce
# provably cannot land against the old node. read_room_state fires only on
# probe 3 (version now TARGET), so exactly one read occurs.
check "wait_for_room() proceeds once the node reports the TARGET version (#4496)" "$rc" "0"
check "wait_for_room() does NOT read/post against the OLD-version node (#4496)" "$READ_CALLS" "1"
check "wait_for_room() consumed 3 version probes before proceeding (#4496)" \
    "$(cat "$NV_IDX_FILE")" "3"

# Scenario B — the room is readable AND the version is TARGET on probe 1 (the
# announce arrives after the update already finished). Must return immediately,
# on the very first probe — no gratuitous extra waiting once the node is on the
# target version.
ANNOUNCE_TARGET_VERSION="$TARGET"
NODE_WAIT_ATTEMPTS=60
READ_CALLS=0
read_room_state() { READ_CALLS=$((READ_CALLS + 1)); return 0; }
NODE_VERSION_SEQ=("$TARGET" "$TARGET")
nv_reset
rc=0
wait_for_room 2>/dev/null || rc=$?
check "wait_for_room() returns immediately when already on TARGET + readable (#4496)" "$rc" "0"
check "wait_for_room() does not over-poll once ready (#4496)" "$READ_CALLS" "1"

# Scenario C — node reaches TARGET version but the room is not YET readable
# (restarted, still loading room state). The gate must keep waiting until BOTH
# hold, not proceed on version alone.
ANNOUNCE_TARGET_VERSION="$TARGET"
NODE_WAIT_ATTEMPTS=60
READ_CALLS=0
# Room readable only from the 3rd probe; version is TARGET throughout.
read_room_state() { READ_CALLS=$((READ_CALLS + 1)); (( READ_CALLS >= 3 )); }
NODE_VERSION_SEQ=("$TARGET" "$TARGET" "$TARGET" "$TARGET")
nv_reset
rc=0
wait_for_room 2>/dev/null || rc=$?
check "wait_for_room() waits for the room even when version is TARGET (#4496)" "$rc" "0"
check "wait_for_room() proceeds only once the room is also readable (#4496)" "$READ_CALLS" "3"

# Scenario D — the node never reaches the target version within the budget
# (update stalled). The gate must fail (exit 1) rather than posting against the
# stuck old node.
ANNOUNCE_TARGET_VERSION="$TARGET"
NODE_WAIT_ATTEMPTS=4
READ_CALLS=0
read_room_state() { READ_CALLS=$((READ_CALLS + 1)); return 0; }   # readable but wrong version
NODE_VERSION_SEQ=("$OLD" "$OLD" "$OLD" "$OLD" "$OLD")
nv_reset
rc=0
wait_for_room 2>/dev/null || rc=$?
check "wait_for_room() fails if the node never reaches TARGET (#4496)" "$rc" "1"

# Restore the streak-fallback stubs / state for any later cases.
ANNOUNCE_TARGET_VERSION=""
node_version() { printf ''; }
read_room_state() {
    READ_CALLS=$((READ_CALLS + 1))
    (( READ_CALLS > READ_FAIL_COUNT ))
}

# ── post_message() ───────────────────────────────────────────────────
#
# The signing-identity fix. post_message MUST hand riverctl the owner key
# via the global `--signing-key-file` override, BEFORE the `message`
# subcommand. Without it riverctl signs with the identity rooms.json holds
# (on nova an unauthorized key the chat-delegate sync can rewrite in), and
# the room contract silently drops the delta on merge — the bug that lost
# the v0.2.67/v0.2.68 announcements while riverctl still exited 0. The
# function is extracted verbatim, so dropping the override (or misplacing it
# after the subcommand) fails these assertions.
eval "$(awk '/^post_message\(\) \{/,/^}/' "$ANNOUNCE_SH")"

RIVER_SRC_DIR="$TMP"
SIGNING_KEY_FILE="$TMP/owner_key.bin"
ROOM_OWNER_VK="OWNERVK111"
MESSAGE="Freenet vX.Y.Z released"
CARGO_ARGS_FILE="$TMP/cargo_args"
CARGO_SKIP_FILE="$TMP/cargo_skip"

# Stubs (inherited by the subshell that runs post_message): `timeout` drops
# its duration and runs the rest; `cargo` records its argv joined plus the
# RIVER_SKIP_CONTRACT_CHECK env it inherits from the command prefix.
timeout() { shift; "$@"; }
cargo() { echo "$*" > "$CARGO_ARGS_FILE"; echo "${RIVER_SKIP_CONTRACT_CHECK:-}" > "$CARGO_SKIP_FILE"; }

( post_message ) >/dev/null 2>&1 || true
cargo_args="$(cat "$CARGO_ARGS_FILE" 2>/dev/null || true)"
cargo_skip="$(cat "$CARGO_SKIP_FILE" 2>/dev/null || true)"

check "post_message signs with the owner key via --signing-key-file before the subcommand" \
    "$(printf '%s' "$cargo_args" | grep -cF -- "--signing-key-file $SIGNING_KEY_FILE message send" || true)" "1"
check "post_message sends to the owner VK" \
    "$(printf '%s' "$cargo_args" | grep -cF -- "message send $ROOM_OWNER_VK" || true)" "1"
check "post_message runs riverctl from the source repo" \
    "$(printf '%s' "$cargo_args" | grep -cF -- "run --quiet -p riverctl" || true)" "1"
check "post_message sets RIVER_SKIP_CONTRACT_CHECK for the riverctl run" \
    "$cargo_skip" "1"

# ── verify_converged() ───────────────────────────────────────────────
#
# The post-send convergence check, the PR's SECOND silent-drop defense.
# riverctl exits 0 even when the room contract silently drops the delta, so
# the script re-reads room state and confirms the message text is present.
# verify_converged is extracted verbatim; read_room_messages (the riverctl
# `message list` GET) is stubbed so the test is hermetic.
#
# The load-bearing property: verify_converged must CAPTURE the listing into a
# variable before grepping, NOT pipe `read_room_messages | grep -qF`. Under
# `set -o pipefail`, a piped `grep -q` exits on first match and SIGPIPEs the
# still-writing producer (exit 141), so pipefail would report a genuinely
# converged message as a FAILURE — the inverse of the bug being fixed. The
# large-output test below pins that: the match is EARLY in a big listing, so a
# piped implementation gets SIGPIPE (rc=141) when grep exits before the
# producer finishes, while capture-then-grep returns 0. (A last-line match
# would NOT trigger it — grep must read all output — which is why the producer
# emits the match first, then a large tail.)
# shellcheck disable=SC2317  # stubs below are called indirectly via eval'd verify_converged
eval "$(awk '/^verify_converged\(\) \{/,/^}/' "$ANNOUNCE_SH")"

# Re-assert pipefail is on (matches the real script's `set -euo pipefail`), so
# the SIGPIPE-resistance test below is meaningful.
set -o pipefail

MESSAGE="Freenet v0.2.75 released: https://example/v0.2.75"

# Message present EARLY, followed by a large tail. A piped
# read_room_messages|grep -qF would SIGPIPE the still-writing producer (rc=141)
# under pipefail and report failure despite the match. Capture-then-grep
# returns 0. Verified: against a piped impl this assertion fails (rc=141);
# against capture-then-grep it passes.
read_room_messages() {
    echo "[15:23:44 - Room Owner]: $MESSAGE"
    for i in $(seq 1 500000); do echo "[old line $i]: filler chatter to overrun the 64KB pipe buffer"; done
}
rc=0
verify_converged || rc=$?
check "verify_converged() returns 0 when present early in large output (no SIGPIPE false-failure)" "$rc" "0"

# Message absent: the delta was silently dropped — must fail (exit nonzero).
read_room_messages() {
    echo "[15:00:00 - Room Owner]: Freenet v0.2.74 released: https://example/v0.2.74"
}
rc=0
verify_converged || rc=$?
check "verify_converged() returns nonzero when the message is absent" "$rc" "1"

# riverctl read itself fails (empty output): must be treated as not-converged.
read_room_messages() { return 1; }
rc=0
verify_converged || rc=$?
check "verify_converged() returns nonzero when the room read fails" "$rc" "1"

# grep -F literalness: a message with regex metacharacters / leading dash is
# matched literally (the `--` and `-F` are load-bearing).
MESSAGE="-n release [v1.2.3] (50%) a.b*c"
read_room_messages() { echo "noise"; echo "x $MESSAGE y"; }
rc=0
verify_converged || rc=$?
check "verify_converged() matches messages with regex/dash metacharacters literally" "$rc" "0"

# ── verify_converged_with_retry() ────────────────────────────────────
#
# The post-send verify must POLL, not read once: cross-node UPDATE convergence
# is ~6-7s and a concurrent gateway restart can delay the first readable read
# further, so a single immediate read false-negatives a message that DID land
# (the v0.2.96 "silent drop" that was actually converged). This wrapper re-reads
# up to VERIFY_ATTEMPTS times and only declares a drop after the budget.
#
# Extracted verbatim (depends on verify_converged, extracted above). The stubs
# key on the loop's VERIFY_ATTEMPT global — read-only in the command-substitution
# subshell, so no counter file needed. VERIFY_INTERVAL=0 keeps the tests instant.
# shellcheck disable=SC2317  # stubs are called indirectly via eval'd functions
eval "$(awk '/^verify_converged_with_retry\(\) \{/,/^}/' "$ANNOUNCE_SH")"
VERIFY_INTERVAL=0

MESSAGE="Freenet v0.2.96 released: https://example/v0.2.96"

# Present immediately: succeeds on attempt 1.
VERIFY_ATTEMPTS=5
read_room_messages() { echo "[t - Room Owner]: $MESSAGE"; }
rc=0; verify_converged_with_retry || rc=$?
check "verify_converged_with_retry() returns 0 when present on the first read" "$rc" "0"
check "verify_converged_with_retry() records attempt 1 when present immediately" "$VERIFY_ATTEMPT" "1"

# THE FIX: still propagating on the first two reads, converges on attempt 3 —
# a single-shot verify would have wrongly reported a silent drop here.
VERIFY_ATTEMPTS=5
read_room_messages() {
    if ((VERIFY_ATTEMPT >= 3)); then
        echo "[t - Room Owner]: $MESSAGE"
    else
        echo "[t]: still propagating, message not converged yet"
    fi
}
rc=0; verify_converged_with_retry || rc=$?
check "verify_converged_with_retry() converges after transient misses (no false silent-drop)" "$rc" "0"
check "verify_converged_with_retry() succeeds on the attempt the message first appears" "$VERIFY_ATTEMPT" "3"

# Genuine silent drop: never converges within the budget → still fails, so a
# real drop is not masked by the retry.
VERIFY_ATTEMPTS=4
read_room_messages() { echo "[t]: unrelated chatter only, message never lands"; }
rc=0; verify_converged_with_retry || rc=$?
check "verify_converged_with_retry() returns nonzero when the message never converges (real drop)" "$rc" "1"

# ── clamp_verify_budget() ────────────────────────────────────────────
#
# The env-override guard: a non-numeric or absurd VERIFY_INTERVAL/VERIFY_ATTEMPTS
# (e.g. VERIFY_INTERVAL=inf) would hang `sleep` in the retry loop forever, so the
# budget must be wall-clock-bounded. clamp_verify_budget rejects anything that is
# not a plain non-negative integer (ATTEMPTS also must be >= 1) and falls back to
# the defaults. Extracted verbatim.
eval "$(awk '/^clamp_verify_budget\(\) \{/,/^}/' "$ANNOUNCE_SH")"

VERIFY_ATTEMPTS=abc; VERIFY_INTERVAL=5; clamp_verify_budget
check "clamp: non-numeric VERIFY_ATTEMPTS falls back to 24" "$VERIFY_ATTEMPTS" "24"

VERIFY_ATTEMPTS=0; VERIFY_INTERVAL=5; clamp_verify_budget
check "clamp: VERIFY_ATTEMPTS=0 (below min) falls back to 24" "$VERIFY_ATTEMPTS" "24"

VERIFY_ATTEMPTS=24; VERIFY_INTERVAL=inf; clamp_verify_budget
check "clamp: non-numeric VERIFY_INTERVAL (inf) falls back to 5" "$VERIFY_INTERVAL" "5"

VERIFY_ATTEMPTS=10; VERIFY_INTERVAL=3; clamp_verify_budget
check "clamp: valid VERIFY_ATTEMPTS is left unchanged" "$VERIFY_ATTEMPTS" "10"
check "clamp: valid VERIFY_INTERVAL is left unchanged" "$VERIFY_INTERVAL" "3"

VERIFY_ATTEMPTS=5; VERIFY_INTERVAL=0; clamp_verify_budget
check "clamp: VERIFY_INTERVAL=0 is valid (tight poll) and preserved" "$VERIFY_INTERVAL" "0"

# ── send_message_checked() exit-code preservation ────────────────────
#
# Regression for the Codex finding: the success path originally used
# `if ! post_message`, under which `set -e` resets `$?` to 0 inside the
# if-body, so a real riverctl failure was logged/exited as rc=0 — masking the
# failed announcement and skipping verification. The fix wraps the send in
# send_message_checked(), which captures the code with `post_message || rc=$?`
# and returns it. send_message_checked is extracted VERBATIM here, so reverting
# it to `if ! post_message` (which yields rc=0 on failure) fails this assertion.
eval "$(awk '/^send_message_checked\(\) \{/,/^}/' "$ANNOUNCE_SH")"

# riverctl send fails: send_message_checked must return riverctl's real code.
post_message() { return 7; }
rc=0
send_message_checked 2>/dev/null || rc=$?
check "send_message_checked() preserves a send failure code (not masked to 0)" "$rc" "7"

# riverctl send succeeds: send_message_checked returns 0.
post_message() { return 0; }
rc=0
send_message_checked 2>/dev/null || rc=$?
check "send_message_checked() returns 0 on a successful send" "$rc" "0"

# ── parse_args(): --target-version flag + positional message (#4496) ──
#
# The version-aware readiness gate hinges on ANNOUNCE_TARGET_VERSION being
# populated from the `--target-version <v>` flag the release-agent passes.
# These drive the REAL extracted parser (not a copy), covering order-
# tolerance, the leading-`v` strip, the `--` separator, and the two error
# branches. `usage` exits 1 in production; the tests stub it to exit 42 so a
# malformed invocation is observable as that code from a subshell without
# printing the usage banner.

# Flag BEFORE the message.
MESSAGE=""; ANNOUNCE_TARGET_VERSION=""
parse_args --target-version 0.2.90 "hello world"
check "parse_args: flag before message sets the message" "$MESSAGE" "hello world"
check "parse_args: flag before message sets the target version" "$ANNOUNCE_TARGET_VERSION" "0.2.90"

# Flag AFTER the message (order-tolerance).
MESSAGE=""; ANNOUNCE_TARGET_VERSION=""
parse_args "second msg" --target-version 0.2.91
check "parse_args: flag after message sets the message" "$MESSAGE" "second msg"
check "parse_args: flag after message sets the target version" "$ANNOUNCE_TARGET_VERSION" "0.2.91"

# Leading `v` is stripped (the agent may send `v0.2.92`).
MESSAGE=""; ANNOUNCE_TARGET_VERSION=""
parse_args --target-version v0.2.92 "msg"
check "parse_args: leading 'v' is stripped from the target version" "$ANNOUNCE_TARGET_VERSION" "0.2.92"

# No flag at all: message set, target version left empty (fallback path).
MESSAGE=""; ANNOUNCE_TARGET_VERSION=""
parse_args "plain message"
check "parse_args: bare message leaves target version empty" "$ANNOUNCE_TARGET_VERSION" ""
check "parse_args: bare message is captured" "$MESSAGE" "plain message"

# `--` separator: the following token is the message even if flag-shaped.
MESSAGE=""; ANNOUNCE_TARGET_VERSION=""
parse_args --target-version 0.2.93 -- "--looks-like-a-flag"
check "parse_args: -- lets a flag-shaped message through" "$MESSAGE" "--looks-like-a-flag"

# Error branch: --target-version with no argument → usage (exit).
rc=0
( usage() { exit 42; }; parse_args --target-version ) >/dev/null 2>&1 || rc=$?
check "parse_args: --target-version without an argument exits via usage" "$rc" "42"

# Error branch: a second positional → usage (exit).
rc=0
( usage() { exit 42; }; parse_args "first" "second" ) >/dev/null 2>&1 || rc=$?
check "parse_args: unexpected extra positional exits via usage" "$rc" "42"

# ── prepare_river_src() ──────────────────────────────────────────────
#
# At the v0.2.172 rollout the announcer built riverctl from river/main, which a
# human had left on a stale branch 415 commits behind, so riverctl refused to
# write. prepare_river_src must build from a detached worktree at origin/main
# that THIS SCRIPT created, and never touch anyone else's checkout.
eval "$(awk '/^prepare_river_src\(\) \{/,/^}/' "$ANNOUNCE_SH")"
eval "$(awk '/^acquire_announce_lock\(\) \{/,/^}/' "$ANNOUNCE_SH")"
eval "$(grep -E '^RIVER_SRC_MARKER=' "$ANNOUNCE_SH")"
eval "$(grep -E '^rgit\(\)' "$ANNOUNCE_SH")"
eval "$(awk '/^drop_worktree_registration\(\) \{/,/^}/' "$ANNOUNCE_SH")"
LOGF="$TMP/log"; : > "$LOGF"
log() { echo "$*" >> "$LOGF"; }
PR="$TMP/prep"; mkdir -p "$PR"
git init -q -b main "$PR/origin" && git -C "$PR/origin" -c user.email=t@t -c user.name=t commit -q --allow-empty -m one
git clone -q "$PR/origin" "$PR/repo"
git -C "$PR/repo" checkout -q -b stale-human-branch
git -C "$PR/origin" -c user.email=t@t -c user.name=t commit -q --allow-empty -m two
new_head="$(git -C "$PR/origin" rev-parse HEAD)"
human_head="$(git -C "$PR/repo" rev-parse HEAD)"
RIVER_REPO="$PR/repo"; RIVER_SRC_DIR="$PR/src"; RIVER_REF="origin/main"
RIVER_FETCH_TIMEOUT=30
GIT_TERMINAL_PROMPT=1   # the function must override this for its own fetch

prepare_river_src
check "prepare_river_src: creates a worktree at the latest origin/main" \
    "$(git -C "$RIVER_SRC_DIR" rev-parse HEAD)" "$new_head"
check "prepare_river_src: writes the ownership marker" "$([[ -f "$RIVER_SRC_DIR/$RIVER_SRC_MARKER" ]] && echo yes)" "yes"
check "prepare_river_src: leaves the human's checkout on its branch and commit" \
    "$(git -C "$RIVER_REPO" rev-parse --abbrev-ref HEAD) $(git -C "$RIVER_REPO" rev-parse HEAD)" "stale-human-branch $human_head"

git -C "$PR/origin" -c user.email=t@t -c user.name=t commit -q --allow-empty -m three
new_head="$(git -C "$PR/origin" rev-parse HEAD)"
prepare_river_src
check "prepare_river_src: second run refreshes the existing worktree" \
    "$(git -C "$RIVER_SRC_DIR" rev-parse HEAD)" "$new_head"

# Never clobber a directory this script did not create: a human's checkout on a
# branch, a human's DETACHED checkout, and a non-empty plain directory.
rc=0; ( RIVER_SRC_DIR="$RIVER_REPO"; prepare_river_src ) >/dev/null 2>&1 || rc=$?
check "prepare_river_src: refuses a branch checkout it did not create" "$rc" "1"
check "prepare_river_src: refusal leaves the branch commit untouched" \
    "$(git -C "$RIVER_REPO" rev-parse HEAD)" "$human_head"
git -C "$PR/repo" worktree add -q --detach "$PR/human-detached" "$human_head"
echo "uncommitted human work" > "$PR/human-detached/notes.txt"
git -C "$PR/human-detached" add notes.txt
rc=0; ( RIVER_SRC_DIR="$PR/human-detached"; prepare_river_src ) >/dev/null 2>&1 || rc=$?
check "prepare_river_src: refuses a human's DETACHED checkout (no marker)" "$rc" "1"
check "prepare_river_src: the detached checkout's staged work survives" \
    "$(git -C "$PR/human-detached" status --short)" "A  notes.txt"
mkdir -p "$PR/plain"; echo x > "$PR/plain/file"
rc=0; ( RIVER_SRC_DIR="$PR/plain"; prepare_river_src ) >/dev/null 2>&1 || rc=$?
check "prepare_river_src: refuses a non-empty directory it did not create" "$rc" "1"

rc=0; ( RIVER_REF="origin/no-such-branch"; prepare_river_src ) >/dev/null 2>&1 || rc=$?
check "prepare_river_src: unresolvable ref fails" "$rc" "1"

# --force: cargo can rewrite a tracked file (Cargo.lock) in the worktree; a
# refresh must still succeed, or the announcer wedges on its own build output.
echo base > "$PR/origin/tracked.txt"; git -C "$PR/origin" add tracked.txt
git -C "$PR/origin" -c user.email=t@t -c user.name=t commit -q -m tracked
prepare_river_src >/dev/null 2>&1
echo "build output" >> "$RIVER_SRC_DIR/tracked.txt"
echo changed > "$PR/origin/tracked.txt"
git -C "$PR/origin" -c user.email=t@t -c user.name=t commit -q -am tracked2
rc=0; prepare_river_src >/dev/null 2>&1 || rc=$?
check "prepare_river_src: refresh succeeds over a dirty tracked file (checkout --force)" "$rc" "0"
check "prepare_river_src: the dirty file is reset to the new commit" "$(cat "$RIVER_SRC_DIR/tracked.txt")" "changed"

# Never prune other people's registrations: a stale worktree entry of someone
# else must survive our run.
git -C "$PR/repo" worktree add -q --detach "$PR/other-agent" "$human_head"
rm -rf "$PR/other-agent"
git -C "$PR/repo" worktree list --porcelain | grep -qF "$PR/other-agent" && other_before=yes || other_before=no
rm -rf "$RIVER_SRC_DIR"; git -C "$PR/repo" worktree prune   # force a fresh create below
git -C "$PR/repo" worktree add -q --detach "$PR/other-agent2" "$human_head"; rm -rf "$PR/other-agent2"
prepare_river_src >/dev/null 2>&1
git -C "$PR/repo" worktree list --porcelain | grep -qF "$PR/other-agent2" && other_after=yes || other_after=no
check "prepare_river_src: another agent's stale worktree registration is NOT pruned" "$other_after" "yes"
git -C "$PR/repo" worktree prune

# Crash recovery and ownership of temporary paths. Leftovers named
# "$RIVER_SRC_DIR.new.*" are removed ONLY if they carry our marker; an unrelated
# directory or a human's worktree at such a path must survive untouched.
rm -rf "$RIVER_SRC_DIR"; git -C "$PR/repo" worktree prune
# (a) a human's registered worktree at ".new" and ".new.human", plus a plain dir.
git -C "$PR/repo" worktree add -q --detach "$RIVER_SRC_DIR.new" "$human_head"
echo precious > "$RIVER_SRC_DIR.new/human.txt"
git -C "$PR/repo" worktree add -q --detach "$RIVER_SRC_DIR.new.human" "$human_head"
echo precious > "$RIVER_SRC_DIR.new.human/human.txt"
mkdir -p "$RIVER_SRC_DIR.new.plain"; echo precious > "$RIVER_SRC_DIR.new.plain/human.txt"
# (b) a marked leftover of a crashed run of ours, registered.
git -C "$PR/repo" worktree add -q --detach "$RIVER_SRC_DIR.new.crashed" "$human_head"
: > "$RIVER_SRC_DIR.new.crashed/$RIVER_SRC_MARKER"
rc=0; prepare_river_src >/dev/null 2>&1 || rc=$?
check "prepare_river_src: succeeds with unrelated .new paths around" "$rc" "0"
check "prepare_river_src: an unmarked '.new' human worktree survives untouched" \
    "$(cat "$RIVER_SRC_DIR.new/human.txt" 2>/dev/null) $(git -C "$PR/repo" worktree list --porcelain | grep -cxF "worktree $RIVER_SRC_DIR.new")" "precious 1"
check "prepare_river_src: an unmarked '.new.human' worktree survives untouched" \
    "$(cat "$RIVER_SRC_DIR.new.human/human.txt" 2>/dev/null) $(git -C "$PR/repo" worktree list --porcelain | grep -cF "$RIVER_SRC_DIR.new.human")" "precious 1"
check "prepare_river_src: an unmarked plain '.new.plain' directory survives untouched" \
    "$(cat "$RIVER_SRC_DIR.new.plain/human.txt" 2>/dev/null)" "precious"
check "prepare_river_src: a marked leftover is cleaned (directory and registration)" \
    "$([[ ! -e "$RIVER_SRC_DIR.new.crashed" ]] && ! git -C "$PR/repo" worktree list --porcelain | grep -qF "$RIVER_SRC_DIR.new.crashed" && echo yes)" "yes"
check "prepare_river_src: the final worktree exists with its marker" \
    "$([[ -f "$RIVER_SRC_DIR/$RIVER_SRC_MARKER" ]] && echo yes)" "yes"
git -C "$PR/repo" worktree remove --force "$RIVER_SRC_DIR.new.human"; git -C "$PR/repo" worktree remove --force "$RIVER_SRC_DIR.new"
rm -rf "$RIVER_SRC_DIR.new.plain"
git -C "$PR/repo" worktree remove --force "$RIVER_SRC_DIR"
mkdir -p "$RIVER_SRC_DIR"
rc=0; prepare_river_src >/dev/null 2>&1 || rc=$?
check "prepare_river_src: an empty directory without a marker is accepted and filled" \
    "$rc $([[ -f "$RIVER_SRC_DIR/$RIVER_SRC_MARKER" ]] && echo marker)" "0 marker"

# Symlinked parent and trailing slash: git records the real path, so a stale
# registration must still be recognised and dropped (else "missing but already
# registered" wedges the script).
mkdir -p "$PR/real-parent"; ln -s "$PR/real-parent" "$PR/link-parent"
rm -rf "$RIVER_SRC_DIR"; git -C "$PR/repo" worktree prune
RIVER_SRC_DIR="$PR/link-parent/sym-src/"; RIVER_SRC_DIR="${RIVER_SRC_DIR%/}"
prepare_river_src >/dev/null 2>&1
rm -rf "$PR/real-parent/sym-src"    # leaves a stale registration (real path)
rc=0; prepare_river_src >/dev/null 2>&1 || rc=$?
check "prepare_river_src: a stale registration under a symlinked parent is dropped and recreated" \
    "$rc $([[ -f "$RIVER_SRC_DIR/$RIVER_SRC_MARKER" ]] && echo marker)" "0 marker"
RIVER_SRC_DIR="$PR/src"
git -C "$PR/repo" worktree prune
rm -rf "$PR/real-parent/sym-src"; git -C "$PR/repo" worktree prune
prepare_river_src >/dev/null 2>&1

# A marked directory whose checkout fails (its admin entry in the repo is gone)
# is discarded and recreated, not left to wedge the announcer.
for g in "$PR/repo"/.git/worktrees/*/gitdir; do
    if [[ "$(cat "$g")" == "$(realpath -m "$RIVER_SRC_DIR")/.git" ]]; then rm -rf "$(dirname "$g")"; fi
done
rc=0; prepare_river_src >/dev/null 2>&1 || rc=$?
check "prepare_river_src: a marked dir with a lost admin entry is recreated" \
    "$rc $(git -C "$RIVER_SRC_DIR" rev-parse --is-inside-work-tree 2>/dev/null) $([[ -f "$RIVER_SRC_DIR/$RIVER_SRC_MARKER" ]] && echo marker)" "0 true marker"

# Fetch failure: logged at ERROR, the last fetched ref is still built, rc 0.
git -C "$PR/origin" -c user.email=t@t -c user.name=t commit -q --allow-empty -m four
before="$(git -C "$RIVER_SRC_DIR" rev-parse HEAD)"
: > "$LOGF"
rc=0; ( timeout() { return 1; }; prepare_river_src ) >/dev/null 2>&1 || rc=$?
check "prepare_river_src: a failed fetch still succeeds (uses the last fetched ref)" "$rc" "0"
check "prepare_river_src: a failed fetch leaves the worktree on the old commit" \
    "$(git -C "$RIVER_SRC_DIR" rev-parse HEAD)" "$before"
check "prepare_river_src: a failed fetch is logged at ERROR" "$(grep -c '^ERROR: git fetch' "$LOGF")" "1"

# The fetch must be non-interactive (GIT_TERMINAL_PROMPT=0, ssh BatchMode) and
# time-bounded: record what timeout's child sees.
seen="$TMP/fetch-env"
( timeout() { echo "$1 prompt=$GIT_TERMINAL_PROMPT ssh=$GIT_SSH_COMMAND" > "$seen"; shift; "$@"; }; prepare_river_src ) >/dev/null 2>&1
check "prepare_river_src: fetch runs under timeout, no terminal prompt, ssh BatchMode" \
    "$(grep -c '^30 prompt=0 ssh=ssh -o BatchMode=yes' "$seen")" "1"

# ── announce.env compatibility ───────────────────────────────────────
# nova's /etc/freenet-release-agent/announce.env sets RIVER_DIR to the river
# checkout (on a branch). A legacy RIVER_DIR must be read as the REPO, and the
# build worktree must come from RIVER_SRC_DIR, so that value keeps working.
eval_defaults() { # prints "REPO SRC" under the given environment
    ( unset RIVER_REPO RIVER_SRC_DIR RIVER_DIR; eval "$1"
      eval "$(grep -E '^(RIVER_REPO|RIVER_SRC_DIR|RIVER_REF)=' "$ANNOUNCE_SH")"
      echo "$RIVER_REPO $RIVER_SRC_DIR" )
}
legacy="/home/ian/code/freenet/river/main"
check "compat: legacy RIVER_DIR (announce.env) is the repo" \
    "$(HOME=/h eval_defaults "RIVER_DIR=$legacy")" "$legacy /h/.cache/river-announce-src"
check "compat: RIVER_REPO wins over a legacy RIVER_DIR" \
    "$(HOME=/h eval_defaults "RIVER_DIR=$legacy; RIVER_REPO=/r")" "/r /h/.cache/river-announce-src"
check "compat: defaults with neither set" \
    "$(HOME=/h eval_defaults ":")" "/h/code/freenet/river/main /h/.cache/river-announce-src"
# End to end: the legacy value, a checkout on a BRANCH, builds from a fresh worktree.
rm -rf "$PR/src"
rc=0; ( RIVER_REPO="$PR/repo"; unset RIVER_DIR; prepare_river_src ) >/dev/null 2>&1 || rc=$?
check "compat: a branch-checked-out repo given as the legacy RIVER_DIR still announces" "$rc" "0"

# ── concurrency: one announce at a time ──────────────────────────────
( exec 9>"$PR/src.lock"; flock 9; sleep 3 ) &
holder=$!
sleep 0.5
rc=0; ( RIVER_LOCK_WAIT=1; acquire_announce_lock ) >/dev/null 2>&1 || rc=$?
check "acquire_announce_lock: a second announce times out while the first holds the lock" "$rc" "1"
wait "$holder" 2>/dev/null || true
rc=0; ( RIVER_LOCK_WAIT=1; acquire_announce_lock ) >/dev/null 2>&1 || rc=$?
check "acquire_announce_lock: succeeds once the lock is free" "$rc" "0"

# ── the whole script, with stub cargo/timeout/git ─────────────────────
# A column-0 grep cannot see a call wrapped in `if false;` or a heredoc, or a
# `cd` reverted to the human's checkout. Run the real script end to end and
# assert what every cargo invocation SEES: its cwd must be RIVER_SRC_DIR, the
# lock fd must be closed in it, and the build runs under `timeout -k 10 <limit>`.
FX="$TMP/full"; mkdir -p "$FX/bin" "$FX/home"
git init -q -b main "$FX/origin"
git -C "$FX/origin" -c user.email=t@t -c user.name=t commit -q --allow-empty -m one
git clone -q "$FX/origin" "$FX/repo"; git -C "$FX/repo" checkout -q -b human-branch
echo k > "$FX/key"; echo '{}' > "$FX/rooms.json"
FULL_MSG="Freenet v9.9.9 released"; echo "$FULL_MSG" > "$FX/messages"
cat > "$FX/bin/cargo" <<STUB
#!/bin/bash
echo "cwd=\$(pwd -P) fd9=\$([[ -e /proc/self/fd/9 ]] && echo open || echo closed) args=\$*" >> "$FX/cargo.log"
case "\$*" in *"message list"*) cat "$FX/messages" ;; esac
exit 0
STUB
cat > "$FX/bin/timeout" <<STUB
#!/bin/bash
echo "\$*" >> "$FX/timeout.log"
exec /usr/bin/timeout "\$@"
STUB
cat > "$FX/bin/git" <<STUB
#!/bin/bash
echo "\$*" >> "$FX/git.log"
exec /usr/bin/git "\$@"
STUB
chmod +x "$FX/bin/"*
# A copy that does not read nova's real /etc/freenet-release-agent/announce.env.
sed 's#/etc/freenet-release-agent/announce.env#/nonexistent/announce.env#g' "$ANNOUNCE_SH" > "$FX/announce.sh"
run_full() { # runs the script copy; prints rc
    : > "$FX/cargo.log"; : > "$FX/timeout.log"; : > "$FX/git.log"
    env -i HOME="$FX/home" PATH="$FX/bin:/usr/bin:/bin" \
        RIVER_REPO="$FX/repo" RIVER_SRC_DIR="$FX/src" RIVER_REF=origin/main \
        SIGNING_KEY_FILE="$FX/key" ROOMS_JSON="$FX/rooms.json" \
        NODE_WAIT_INTERVAL=0 VERIFY_INTERVAL=0 VERIFY_ATTEMPTS=2 \
        bash "${1:-$FX/announce.sh}" "$FULL_MSG" >"$FX/out" 2>&1
    echo $?
}
rc=$(run_full)
if [[ "$rc" != 0 ]]; then sed 's/^/    | /' "$FX/out" >&2; fi
check "whole script: runs to success with stubs" "$rc" "0"
src_real="$(cd "$FX/src" 2>/dev/null && pwd -P)"
n_calls=$(grep -c '^cwd=' "$FX/cargo.log" || true)
n_bad=$(grep -c "^cwd=$src_real " "$FX/cargo.log" || true)
check "whole script: cargo was invoked (build, probe, send, verify)" "$([[ "$n_calls" -ge 4 ]] && echo yes)" "yes"
check "whole script: EVERY cargo invocation runs in RIVER_SRC_DIR, never the human's checkout" "$n_bad" "$n_calls"
check "whole script: the lock fd is closed in cargo" "$(grep -c 'fd9=open' "$FX/cargo.log" || true)" "0"
check "whole script: the build runs under timeout -k 10 <limit>" \
    "$(grep -c '^-k 10 1800 cargo build' "$FX/timeout.log" || true)" "1"
check "whole script: every git fetch/checkout/worktree call disables auto-gc" \
    "$(grep -E ' (fetch|checkout|worktree) ' "$FX/git.log" | grep -vc 'gc.auto=0' || true)" "0"
check "whole script: the human's checkout stays on its branch" "$(git -C "$FX/repo" branch --show-current)" "human-branch"

# Mutations of the call itself must fail this test, not just the grep pin.
for wrap in 'if false; then prepare_river_src || exit 1; fi' ": <<'DEAD'
prepare_river_src || exit 1
DEAD" 'true'; do
    awk -v w="$wrap" '/^prepare_river_src \|\| exit 1$/ {print w; next} {print}' "$FX/announce.sh" > "$FX/mut.sh"
    rm -rf "$FX/src"; git -C "$FX/repo" worktree prune
    mrc=$(run_full "$FX/mut.sh")
    check "whole script: a dead prepare_river_src call ($(printf '%s' "$wrap" | head -1)) fails the run" "$([[ "$mrc" != 0 ]] && echo yes)" "yes"
done
# cd reverted to the human's checkout in build_riverctl must be seen.
sed 's#^build_riverctl() {#build_riverctl() { cd "$RIVER_REPO"; #' "$FX/announce.sh" > "$FX/mut.sh"
sed -i '/^build_riverctl() {/,/^}/ s#cd "$RIVER_SRC_DIR" || return 1#:#' "$FX/mut.sh"
rm -rf "$FX/src"; git -C "$FX/repo" worktree prune
run_full "$FX/mut.sh" >/dev/null
bad=$(grep -vc "^cwd=$(cd "$FX/src" && pwd -P) " "$FX/cargo.log" || true)
check "whole script: a build_riverctl cd reverted to the human's checkout is detected" "$([[ "$bad" -ge 1 ]] && echo yes)" "yes"
rm -rf "$FX/src"; git -C "$FX/repo" worktree prune

# ── call-site pin ────────────────────────────────────────────────────
# The function tests above call prepare_river_src directly, so they stay green
# if the script stops calling it. Pin the call: it must appear at statement
# position (column 0, not commented out, not stubbed to `true`), before the
# first build, with the lock taken first.
call_line=$(grep -nE '^prepare_river_src( \|\| exit 1)?$' "$ANNOUNCE_SH" | head -1 | cut -d: -f1 || true)
lock_line=$(grep -nE '^acquire_announce_lock( \|\| exit 1)?$' "$ANNOUNCE_SH" | head -1 | cut -d: -f1 || true)
build_line=$(grep -nE '^if ! build_riverctl' "$ANNOUNCE_SH" | head -1 | cut -d: -f1 || true)
check "call site: prepare_river_src is called at statement position" "$([[ -n "$call_line" ]] && echo yes)" "yes"
check "call site: prepare_river_src exits the script on failure" \
    "$(sed -n "${call_line:-0}p" "$ANNOUNCE_SH")" "prepare_river_src || exit 1"
check "call site: prepare_river_src runs before the first build" \
    "$([[ -n "$call_line" && -n "$build_line" && "$call_line" -lt "$build_line" ]] && echo yes)" "yes"
check "call site: the lock is taken before prepare_river_src" \
    "$([[ -n "$lock_line" && -n "$call_line" && "$lock_line" -lt "$call_line" ]] && echo yes)" "yes"
# No top-level (column 0) cd into the source dir may precede the call.
first_cd=$(awk '/^cd .*RIVER_SRC_DIR/ {print NR; exit}' "$ANNOUNCE_SH" || true)
check "call site: no top-level cd into the source dir before the call" \
    "$([[ -z "$first_cd" || "$first_cd" -gt "${call_line:-0}" ]] && echo yes)" "yes"

# ── result ───────────────────────────────────────────────────────────

if (( FAILURES > 0 )); then
    echo "$FAILURES announce-to-river.sh test(s) failed" >&2
    exit 1
fi
echo "All announce-to-river.sh tests passed."
