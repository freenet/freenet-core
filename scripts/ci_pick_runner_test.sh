#!/usr/bin/env bash
# Tests for scripts/ci_pick_runner.sh and its wiring in ci.yml.
set -euo pipefail
cd "$(dirname "$0")/.."

fails=0
check() { # check WHAT WANT GOT
    if [[ $2 == "$3" ]]; then echo "ok - $1"; else echo "FAIL - $1: want '$2', got '$3'"; fails=$((fails + 1)); fi
}
pick() { # pick VEGA_CI [HEAD_REPO] [EVENT]
    NOW=1800000000 VEGA_CI=$1 HEAD_REPO=${2-freenet/freenet-core} EVENT_NAME=${3-pull_request} \
        REPO=freenet/freenet-core bash scripts/ci_pick_runner.sh 2> /dev/null
}

check "a free VM takes the job" simulation=vega "$(pick '1800000000 1')"
check "a status of 5 minutes is still good" simulation=vega "$(pick '1799999700 2')"
check "an older one is not" simulation= "$(pick '1799999699 2')"
check "a clock slightly ahead" simulation=vega "$(pick '1800000060 1')"
check "a clock far ahead" simulation= "$(pick '1800000061 1')"
check "no free VM" simulation= "$(pick '1800000000 0')"
check "008 is a number" simulation=vega "$(pick '1800000000 008')"
check "no variable" simulation= "$(pick '')"
check "garbage" simulation= "$(pick 'on')"
check "garbage after a good status" simulation= "$(pick $'1800000000 1\nx=y')"
check "a fork" simulation= "$(pick '1800000000 1' someone/freenet-core)"
check "a deleted fork" simulation= "$(pick '1800000000 1' '')"
check "a release push" simulation= "$(pick '1800000000 1' freenet/freenet-core push)"
check "a merge queue entry" simulation= "$(pick '1800000000 1' '' merge_group)"

ci=$(python3 -c '
import json, yaml
print(json.dumps(yaml.safe_load(open(".github/workflows/ci.yml"))["jobs"]))')
job() { jq -r --arg job "$1" ".[\$job] | $2" <<<"$ci"; }
check "the check runs on a free runner" ubuntu-latest "$(job pick_runner '.["runs-on"]')"
check "Simulation waits for the check" pick_runner "$(job test_simulation .needs)"
# Without a status function a failed check would skip Simulation, and GitHub
# counts a skipped required check as passed.
check "Simulation runs even if the check fails" true "$(job test_simulation '.if | startswith("!cancelled() &&")')"
check "Simulation falls back to the paid runner" true \
    "$(job test_simulation ".[\"runs-on\"] | endswith(\"|| needs.pick_runner.outputs.simulation || 'ubicloud-standard-16' }}\")")"
# Wrong wiring here would send forks to our machine, or nobody.
picked() { job pick_runner ".steps[] | select(.id == \"pick\") | $1"; }
check "the head repo is the pull request's" '${{ github.event.pull_request.head.repo.full_name }}' "$(picked .env.HEAD_REPO)"
check "the repo is ours" '${{ github.repository }}' "$(picked .env.REPO)"
check "the event" '${{ github.event_name }}' "$(picked .env.EVENT_NAME)"
check "the status of Vega" '${{ vars.VEGA_CI }}' "$(picked .env.VEGA_CI)"
check "the result reaches the job output" 'bash scripts/ci_pick_runner.sh | tee -a "$GITHUB_OUTPUT"' "$(picked .run)"
check "the job output" '${{ steps.pick.outputs.simulation }}' "$(job pick_runner .outputs.simulation)"

((fails == 0)) || { echo "$fails failed"; exit 1; }
