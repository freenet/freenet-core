#!/usr/bin/env bash
# Decides whether a merge queue entry may skip Unit & Integration because the
# same git tree already passed that job on the PR (ci.yml, `queue_unit_check`).
#
# A PR run tests the merge of the PR into main, not the PR head. If main has
# not moved since, the queue commit has the same tree, and running the suite
# again tests identical files. Trees are compared, never PR head SHAs: the same
# head merged into a newer main is different code and must be tested.
#
# The API does not say which merge commit a PR run tested, so a passing PR run
# uploads an artifact named after its tree (`--artifact-name` prints the name,
# so both sides build it here). An artifact is only a pointer: the skip also
# needs the run it came from to be a ci.yml pull_request run of the queued PR's
# current head whose Unit & Integration job concluded `success`.
#
# Every other outcome (no match, a release entry, any failed or odd lookup)
# writes `skip=false`, which means the full run. The script always exits 0.
#
# Inputs (env): GITHUB_EVENT_NAME, GITHUB_REF, GITHUB_REPOSITORY, GH_TOKEN,
# GITHUB_OUTPUT, MERGE_COMMIT_MSG; optional GITHUB_STEP_SUMMARY. Run from a
# checkout of the commit under test.
# Tests: scripts/queue_unit_check_test.sh

set -uo pipefail

tested_tree() { git rev-parse --verify --quiet 'HEAD^{tree}'; }
artifact_name() { echo "unit-integration-passed-$1"; }

if [ "${1:-}" = "--artifact-name" ]; then
    TREE=$(tested_tree) || exit 1
    artifact_name "$TREE"
    exit 0
fi

finish() {
    local skip="$1" why="$2"
    echo "skip=$skip" >> "$GITHUB_OUTPUT"
    if [ "$skip" = true ]; then why="Unit & Integration skipped: $why"; else why="Unit & Integration runs in full: $why"; fi
    echo "$why"
    [ -z "${GITHUB_STEP_SUMMARY:-}" ] || echo "$why" >> "$GITHUB_STEP_SUMMARY"
    exit 0
}

[ "${GITHUB_EVENT_NAME:-}" = merge_group ] || finish false "not a merge queue entry."
[[ "${MERGE_COMMIT_MSG:-}" != "build: release"* ]] || finish false "release entry."
[ -n "${MERGE_COMMIT_MSG:-}" ] || finish false "no merge commit message, so a release entry cannot be ruled out."

[[ "${GITHUB_REF:-}" =~ ^refs/heads/gh-readonly-queue/main/pr-([0-9]+)-[0-9a-f]{40}$ ]] \
    || finish false "cannot read the PR number from '${GITHUB_REF:-}'."
PR="${BASH_REMATCH[1]}"
API="repos/$GITHUB_REPOSITORY"

TREE=$(tested_tree) || finish false "cannot read the queue commit's tree."
HEAD_SHA=$(gh api "$API/pulls/$PR" --jq .head.sha) || finish false "looking up PR #$PR failed."
[[ "$HEAD_SHA" =~ ^[0-9a-f]{40}$ ]] || finish false "PR #$PR has no readable head commit."

ARTIFACTS=$(gh api "$API/actions/artifacts?name=$(artifact_name "$TREE")&per_page=100") \
    || finish false "looking up a passing run of tree $TREE failed."
RUN_IDS=$(jq -r --arg head "$HEAD_SHA" \
    '[.artifacts[] | select(.workflow_run.head_sha == $head) | .workflow_run.id] | unique | .[]' \
    <<< "$ARTIFACTS") || finish false "unexpected answer to the artifact lookup."

for RUN_ID in $RUN_IDS; do
    RUN=$(gh api "$API/actions/runs/$RUN_ID") || finish false "looking up run $RUN_ID failed."
    jq -e --arg head "$HEAD_SHA" '.event == "pull_request" and .head_sha == $head
        and .path == ".github/workflows/ci.yml"' <<< "$RUN" > /dev/null || continue
    JOBS=$(gh api "$API/actions/runs/$RUN_ID/jobs?filter=latest&per_page=100") \
        || finish false "looking up the jobs of run $RUN_ID failed."
    if jq -e '[.jobs[] | select(.name == "Unit & Integration") | .conclusion] == ["success"]' \
        <<< "$JOBS" > /dev/null; then
        finish true "tree $TREE already passed on PR #$PR in https://github.com/$GITHUB_REPOSITORY/actions/runs/$RUN_ID"
    fi
done
finish false "no passing PR #$PR run of tree $TREE (main moved since, or there is no record)."
