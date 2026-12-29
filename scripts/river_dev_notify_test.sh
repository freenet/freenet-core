#!/usr/bin/env bash
# Guards the dev-room alerts sent through .github/actions/river-dev-notify.
#
# riverctl refuses a message over the room's max_message_size (1000 bytes by
# default, counted after encryption). Both v0.2.172 release alerts were longer
# than that, so the action retried for 12 minutes, blamed the gateway and
# exited 0: nobody was told. Two halves:
#   1. every message a workflow passes to the action fits the action's limit;
#   2. the action's own posting step, run against a fake riverctl, cuts a
#      message that is too long anyway (a long PR title) and keeps its link.
#
# Run manually: bash scripts/river_dev_notify_test.sh
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ACTION="$REPO_ROOT/.github/actions/river-dev-notify/action.yml"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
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

# The posting step's script, exactly as the action runs it.
python3 - "$ACTION" >"$TMP/post.sh" <<'PY'
import re, sys, textwrap
text = open(sys.argv[1], encoding="utf-8").read()
step = text.split("- name: Post to the dev room", 1)[1]
print(textwrap.dedent(re.search(r"^      run: \|\n((?:        .*\n|\n)+)", step, re.M).group(1)))
PY
check "the action's posting step was found" "$(grep -c 'riverctl --config-dir' "$TMP/post.sh")" 1

LIMIT="$(sed -n 's/^max_bytes=\([0-9]*\)$/\1/p' "$TMP/post.sh")"
check "the action has a byte limit below the room's 1000, with room for encryption" \
    "$([[ -n "$LIMIT" && "$LIMIT" -le 950 ]] && echo yes || echo "no: '$LIMIT'")" yes
LIMIT="${LIMIT:-900}"

# --- 1. every message in the workflows ---------------------------------------
# One line per use of the action: <file>:<line> <bytes> <broken doc links>.
# Expressions count at the width of what they expand to; one not listed counts
# as 40 bytes, the longest fixed value (a commit SHA). Free text such as a PR
# title can be longer, which is what part 2 is for.
python3 - "$REPO_ROOT" >"$TMP/messages" <<'PY'
import pathlib, re, sys
root = pathlib.Path(sys.argv[1])
WIDTH = {"github.server_url": len("https://github.com"),
         "github.repository": len("freenet/freenet-core"),
         "github.run_id": 12}
headings = re.findall(r"^#+ (.*)$", (root / "docs/RELEASING.md").read_text(encoding="utf-8"), re.M)
anchors = {re.sub(r"[^\w\- ]", "", h.lower()).replace(" ", "-") for h in headings}
for wf in sorted((root / ".github/workflows").glob("*.y*ml")):
    lines = wf.read_text(encoding="utf-8").splitlines()
    for i, line in enumerate(lines):
        if not re.match(r"\s*(- )?uses: \./\.github/actions/river-dev-notify\s*$", line):
            continue
        size, broken = "no-one-line-message", "none"
        for later in lines[i + 1:]:
            if re.match(r"\s*- ", later):
                break
            m = re.match(r'\s*message: "(.*)"\s*$', later)
            if m:
                msg = re.sub(r"\\U([0-9A-Fa-f]{8})", lambda u: chr(int(u[1], 16)), m[1])
                broken = ",".join(a for a in re.findall(r"RELEASING\.md#([\w-]+)", msg)
                                  if a not in anchors) or "none"
                msg = re.sub(r"\$\{\{\s*(.*?)\s*\}\}", lambda e: "x" * WIDTH.get(e[1], 40), msg)
                size = len(msg.encode())
                break
        print(f"{wf.name}:{i + 1}", size, broken)
PY
check "every use of the action in the workflows was read" "$(wc -l <"$TMP/messages")" \
    "$(cat "$REPO_ROOT"/.github/workflows/*.y*ml | grep -cE '^[^#]*uses:.*river-dev-notify')"
check "the workflows do use the action" "$([[ -s "$TMP/messages" ]] && echo yes)" yes
while read -r where size broken; do
    check "$where: message fits $LIMIT bytes ($size)" \
        "$([[ "$size" =~ ^[0-9]+$ && "$size" -le "$LIMIT" ]] && echo yes || echo "no: $size")" yes
    check "$where: its docs/RELEASING.md links point at a heading" "$broken" none
done <"$TMP/messages"

# --- 2. the action's own handling --------------------------------------------
mkdir "$TMP/bin"
# Like the real one: refuses text that is over 1000 bytes once encrypted, or
# that is not valid UTF-8.
cat >"$TMP/bin/riverctl" <<'SH'
#!/usr/bin/env bash
msg="${*: -1}"
echo call >>"$OUT/calls"
[[ -z "${GATEWAY_DOWN:-}" ]] || exit 1
[ "$(printf '%s' "$msg" | wc -c)" -le 975 ] || exit 1
printf '%s' "$msg" | iconv -f UTF-8 -t UTF-8 >/dev/null || exit 1
printf '%s' "$msg" >"$OUT/sent"
SH
printf '#!/bin/sh\n' >"$TMP/bin/sleep"
chmod +x "$TMP/bin/riverctl" "$TMP/bin/sleep"
RUN_URL="https://github.com/freenet/freenet-core/actions/runs/47390826160"

post() {
    # post <message>: run the step as GitHub does; sets OUT, RC, SENT and CALLS.
    OUT="$(mktemp -d "$TMP/run.XXXX")"
    export OUT
    : >"$OUT/calls"
    env PATH="$TMP/bin:$PATH" MESSAGE="$1" BOT_CONFIG=e30= ROOM_ID=room NODE_URL=ws://node \
        GITHUB_SERVER_URL=https://github.com GITHUB_REPOSITORY=freenet/freenet-core \
        GITHUB_RUN_ID=47390826160 \
        bash --noprofile --norc -eo pipefail "$TMP/post.sh" >"$OUT/log" 2>&1
    RC=$?
    SENT="$(cat "$OUT/sent" 2>/dev/null)"
    CALLS="$(wc -l <"$OUT/calls")"
}
bytes() { printf '%s' "$1" | wc -c; }
repeat() { printf "$1%.0s" $(seq "$2"); }

short="main CI failed: $RUN_URL"
post "$short"
check "a short message is sent unchanged" "$SENT" "$short"
check "  with no size warning" "$(grep -c 'limit' "$OUT/log")" 0

exact="$(repeat a "$LIMIT")"
post "$exact"
check "a message of exactly the limit is sent unchanged" "$SENT" "$exact"

pr_url="https://github.com/freenet/freenet-core/pull/6516"
for filler in 'word ' 'é' '🚨'; do
    # One to four bytes of padding move the cut to every offset in a character.
    for pad in a aa aaa aaaa; do
        post "$pad$(repeat "$filler" 600) $pr_url"
        check "over-long ('$filler', $pad): sent on the first attempt" "$CALLS:$RC" 1:0
        check "  and at most the limit" "$([[ -n "$SENT" && "$(bytes "$SENT")" -le "$LIMIT" ]] && echo yes)" yes
        check "  and it starts with the original text" "${SENT:0:$((${#pad} + 1))}" "$pad${filler:0:1}"
        check "  and it says it was cut" "$(grep -c ' \[cut\] ' <<<"$SENT")" 1
        check "  and it ends with the original link" "${SENT##* }" "$pr_url"
    done
done
check "the log gives the size and the limit" \
    "$(grep -cE "^::warning::.*2454 bytes.*$LIMIT" "$OUT/log")" 1

post "$(repeat 'word ' 600)"
check "over-long with no link of its own: ends with the run link" "${SENT##* }" "$RUN_URL"
post "$(repeat a 600) https://$(repeat b 1200)"
check "over-long because of its last word: ends with the run link" "${SENT##* }" "$RUN_URL"

export GATEWAY_DOWN=1
post "$short"
unset GATEWAY_DOWN
check "a gateway that stays down: 7 attempts, and the job does not fail" "$CALLS:$RC" 7:0
check "  and it warns" "$(grep -c '^::warning::Failed to send' "$OUT/log")" 1

if [[ "$FAILURES" -gt 0 ]]; then
    echo "$FAILURES check(s) failed" >&2
    exit 1
fi
echo "All river-dev-notify checks passed"
