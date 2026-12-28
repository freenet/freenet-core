#!/usr/bin/env bash
# Tests for the merge queue duplicate check: scripts/queue_unit_check.sh against
# a stubbed `gh`, and ci.yml's wiring of it into Unit & Integration.
#
# The failure guarded here is a skip that should have been a full run: untested
# code would then merge behind a green required check. So one case skips, and
# every other case changes one thing about it and must run in full.
#
# Run manually with: bash scripts/queue_unit_check_test.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CHECKER="$SCRIPT_DIR/queue_unit_check.sh"
CI_YML="${CI_YML:-$REPO_ROOT/.github/workflows/ci.yml}"
LINTER="$REPO_ROOT/.github/scripts/check_release_dry_run.py"
command -v jq > /dev/null || { echo "FAIL - this test needs jq" >&2; exit 2; }
TEST_TMP=$(mktemp -d)
trap 'rm -rf "$TEST_TMP"' EXIT

FAILURES=0
check() {
    local desc="$1" actual="$2" expected="$3"
    if [[ "$actual" == "$expected" ]]; then
        echo "ok   - $desc"
    else
        echo "FAIL - $desc (got '$actual', expected '$expected')" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

# --- 1. the decision ---------------------------------------------------------

HEAD_SHA=$(printf 'a%.0s' {1..40})
OTHER_SHA=$(printf 'b%.0s' {1..40})
BASE_SHA=$(printf 'c%.0s' {1..40})

# The queue commit under test.
WORK="$TEST_TMP/work"
git init -q "$WORK"
echo content > "$WORK/file"
git -C "$WORK" add file
git -C "$WORK" -c user.name=t -c user.email=t@example.com -c commit.gpgsign=false \
    commit -q --no-verify -m "queue commit"
TREE=$(git -C "$WORK" rev-parse 'HEAD^{tree}')

# Serves $FIX/<endpoint>.json. The artifact list answers by exact name, as
# GitHub does. A missing fixture is an API error.
mkdir -p "$TEST_TMP/bin"
cat > "$TEST_TMP/bin/gh" <<'STUB'
#!/usr/bin/env bash
[ "$1" = api ] || exit 1
case "$2" in
    repos/o/r/pulls/7) f=pull ;;
    "repos/o/r/actions/artifacts?name="*) n="${2#*name=}"; f="artifacts-${n%%&*}"
        [ -e "$FIX/artifacts-down" ] || [ -e "$FIX/$f.json" ] || { echo '{"total_count":0,"artifacts":[]}'; exit 0; } ;;
    "repos/o/r/actions/runs/"*/jobs\?filter=latest*) f="${2#repos/o/r/actions/runs/}"; f="jobs-${f%%/*}" ;;
    "repos/o/r/actions/runs/"*) f="run-${2##*/}" ;;
    *) exit 1 ;;
esac
[ -e "$FIX/$f.json" ] || { echo "HTTP 502" >&2; exit 1; }
if [ "${3:-}" = --jq ]; then jq -r "$4" "$FIX/$f.json"; else cat "$FIX/$f.json"; fi
STUB
chmod +x "$TEST_TMP/bin/gh"

artifact() { echo "{\"artifacts\":[{\"workflow_run\":{\"id\":$1,\"head_sha\":\"$2\"}}]}"; }
run_json() { echo "{\"event\":\"$1\",\"head_sha\":\"$2\",\"path\":\"$3\"}"; }
jobs_json() { echo "{\"jobs\":[{\"name\":\"Fmt\",\"conclusion\":\"success\"},{\"name\":\"Unit & Integration\",\"conclusion\":$1}]}"; }

# Resets to the one state that may skip; each case then changes one thing.
reset() {
    export FIX="$TEST_TMP/fix"
    rm -rf "$FIX"; mkdir -p "$FIX"
    ARTIFACTS="$FIX/artifacts-unit-integration-passed-$TREE.json"
    echo "{\"head\":{\"sha\":\"$HEAD_SHA\"}}" > "$FIX/pull.json"
    artifact 11 "$HEAD_SHA" > "$ARTIFACTS"
    run_json pull_request "$HEAD_SHA" .github/workflows/ci.yml > "$FIX/run-11.json"
    jobs_json '"success"' > "$FIX/jobs-11.json"
    EVENT=merge_group; MSG="fix: x (#7)"; DIR="$WORK"
    REF="refs/heads/gh-readonly-queue/main/pr-7-$BASE_SHA"
}
# Prints "<exit code> <everything written to GITHUB_OUTPUT>".
decide() {
    local rc=0
    : > "$TEST_TMP/out"
    (cd "$DIR" && PATH="$TEST_TMP/bin:$PATH" GITHUB_EVENT_NAME="$EVENT" GITHUB_REF="$REF" \
        GITHUB_REPOSITORY=o/r GITHUB_OUTPUT="$TEST_TMP/out" GITHUB_STEP_SUMMARY="" \
        MERGE_COMMIT_MSG="$MSG" bash "$CHECKER") > "$TEST_TMP/log" 2>&1 || rc=$?
    echo "$rc $(paste -sd' ' - < "$TEST_TMP/out")"
}
FULL="0 skip=false"

reset
check "skips when the queue commit's tree passed on the PR" "$(decide)" "0 skip=true"
check "names the run that passed" "$(grep -c 'actions/runs/11$' "$TEST_TMP/log")" "1"

reset; rm "$ARTIFACTS"; artifact 11 "$HEAD_SHA" > "$FIX/artifacts-unit-integration-passed-$OTHER_SHA.json"
check "full run when the PR passed on a different tree" "$(decide)" "$FULL"
reset; MSG="build: release 0.2.200"
check "full run for a release entry, even with a matching tree" "$(decide)" "$FULL"
reset; MSG=""
check "full run when the merge commit message is missing" "$(decide)" "$FULL"
reset; EVENT=push; REF=refs/heads/release/v0.2.200
check "full run for a push to release/v*" "$(decide)" "$FULL"
reset; EVENT=pull_request
check "full run for a pull request" "$(decide)" "$FULL"
reset; REF=refs/heads/main
check "full run when the ref names no PR" "$(decide)" "$FULL"

reset; rm "$FIX/pull.json"
check "full run when the PR lookup fails" "$(decide)" "$FULL"
reset; echo '{}' > "$FIX/pull.json"
check "full run when the PR has no head commit" "$(decide)" "$FULL"
reset; rm "$ARTIFACTS"; touch "$FIX/artifacts-down"
check "full run when the artifact lookup fails" "$(decide)" "$FULL"
reset; echo 'not json' > "$ARTIFACTS"
check "full run when the artifact answer is not JSON" "$(decide)" "$FULL"
reset; rm "$FIX/run-11.json"
check "full run when the run lookup fails" "$(decide)" "$FULL"
reset; rm "$FIX/jobs-11.json"
check "full run when the jobs lookup fails" "$(decide)" "$FULL"
reset; DIR="$TEST_TMP"
check "full run when the tree cannot be read" "$(GIT_CEILING_DIRECTORIES="$TEST_TMP" decide)" "$FULL"

reset; artifact 11 "$OTHER_SHA" > "$ARTIFACTS"
check "full run when the record is from another head commit" "$(decide)" "$FULL"
reset; run_json pull_request "$OTHER_SHA" .github/workflows/ci.yml > "$FIX/run-11.json"
check "full run when the run itself is of another head commit" "$(decide)" "$FULL"
reset; run_json workflow_dispatch "$HEAD_SHA" .github/workflows/ci.yml > "$FIX/run-11.json"
check "full run when the record is not from a pull_request run" "$(decide)" "$FULL"
reset; run_json pull_request "$HEAD_SHA" .github/workflows/other.yml > "$FIX/run-11.json"
check "full run when the record is from another workflow" "$(decide)" "$FULL"
for c in '"failure"' '"cancelled"' '"skipped"' null; do
    reset; jobs_json "$c" > "$FIX/jobs-11.json"
    check "full run when the job's latest conclusion is $c" "$(decide)" "$FULL"
done
reset; echo '{"jobs":[]}' > "$FIX/jobs-11.json"
check "full run when the run has no such job" "$(decide)" "$FULL"

reset
echo "{\"artifacts\":[{\"workflow_run\":{\"id\":10,\"head_sha\":\"$HEAD_SHA\"}},{\"workflow_run\":{\"id\":11,\"head_sha\":\"$HEAD_SHA\"}}]}" > "$ARTIFACTS"
cp "$FIX/run-11.json" "$FIX/run-10.json"; jobs_json '"failure"' > "$FIX/jobs-10.json"
check "skips when a second run of the same tree passed" "$(decide)" "0 skip=true"

check "--artifact-name names the tree of the checkout" \
    "$(cd "$WORK" && bash "$CHECKER" --artifact-name)" "unit-integration-passed-$TREE"

# --- 2. ci.yml ---------------------------------------------------------------

WIRING=$(python3 - "$LINTER" "$CI_YML" <<'PY'
import importlib.util, sys
spec = importlib.util.spec_from_file_location("lint", sys.argv[1]); m = importlib.util.module_from_spec(spec)
sys.modules["lint"] = m
spec.loader.exec_module(m)
jobs = {j.name: j for j in m.parse_workflow(open(sys.argv[2]).read())[0]}
out = "needs.queue_unit_check.outputs.skip"
guard = f"{out} != 'true'"
q, t = jobs["queue_unit_check"], jobs["test_unit"]
cond = lambda x: " ".join(m._unwrap(x.keys.get("if", "")).split())
print("check-if", cond(q), sep="\t")
print("check-runner", q.keys["runs-on"], sep="\t")
print("check-runs-script", sum((s.run or "").strip() == "bash scripts/queue_unit_check.sh" for s in q.steps), sep="\t")
print("needs", ",".join(t.needs), sep="\t")
print("runner", m._unwrap(t.keys["runs-on"].strip('"')), sep="\t")
print("not-cancelled", cond(t).startswith("!cancelled() && ("), sep="\t")
print("unguarded", [s.keys.get("name") or s.keys.get("uses") for s in t.steps
                    if not (cond(s) == guard or cond(s).startswith(guard + " && ")) or "||" in cond(s)], sep="\t")
last = t.steps[-2:]
print("record", [s.keys.get("name") for s in last], sep="\t")
print("record-pr-only-on-success", all("github.event_name == 'pull_request'" in cond(s)
      and not any(f in cond(s) for f in ("always()", "cancelled()", "failure()")) for s in last), sep="\t")
PY
)
wired() { awk -F'\t' -v k="$1" '$1 == k {print $2}' <<< "$WIRING"; }
check "the check runs only on merge queue entries" "$(wired check-if)" "github.event_name == 'merge_group'"
check "the check itself does not hold a Ubicloud runner" "$(wired check-runner)" "ubuntu-latest"
check "the check runs the tested script" "$(wired check-runs-script)" "1"
check "Unit & Integration waits for the check" "$(wired needs)" "queue_unit_check"
check "only skip == 'true' gives up the heavy runner" "$(wired runner)" \
    "needs.queue_unit_check.outputs.skip == 'true' && 'ubuntu-latest' || 'ubicloud-standard-16'"
check "a failed or skipped check cannot skip Unit & Integration" "$(wired not-cancelled)" "True"
check "every step runs unless skip == 'true'" "$(wired unguarded)" "[]"
check "the tested tree is recorded after every test step" "$(wired record)" "['Name the tested tree', 'Record the tested tree']"
check "the tested tree is recorded only by a passing PR run" "$(wired record-pr-only-on-success)" "True"

if [ "$FAILURES" -gt 0 ]; then
    echo "$FAILURES check(s) failed" >&2
    exit 1
fi
echo "All merge queue duplicate check tests passed."
