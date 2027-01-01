#!/usr/bin/env bash
# Tests for job-started.sh. A stand-in for the runner's worker calls the hook the
# way the runner does, and then runs a step whatever the hook returned, as the
# runner does for `if: always()`.
set -euo pipefail
cd "$(dirname "$0")"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fails=0

cat > "$tmp/worker" <<'W'
bash -e -o pipefail job-started.sh > /dev/null && hook=passed || hook=failed
echo "step ran, hook $hook"
W

check() { # check WHAT WANT REPOSITORY WORKFLOW_REF EVENT
    local got
    got=$(env GITHUB_REPOSITORY="$3" GITHUB_WORKFLOW_REF="$4" GITHUB_EVENT_NAME="$5" \
        bash "$tmp/worker" 2> /dev/null) || got="killed $?${got:+, $got}"
    if [[ $got == "$2" ]]; then
        echo "ok - $1"
    else
        echo "FAIL - $1: want '$2', got '$got'"
        fails=$((fails + 1))
    fi
}

repo=freenet/freenet-core
nightly=$repo/.github/workflows/netcheck-nightly.yml
runs='step ran, hook passed'
refused='killed 137'

check "the nightly" "$runs" $repo $nightly@refs/heads/main schedule
check "the nightly, started by hand" "$runs" $repo $nightly@refs/heads/some-branch workflow_dispatch
check "a pull request" "$refused" $repo $repo/.github/workflows/ci.yml@refs/pull/1/merge pull_request
check "a pull request that edits the nightly" "$refused" $repo $nightly@refs/pull/1/merge pull_request
check "the nightly on pull_request_target" "$refused" $repo $nightly@refs/heads/main pull_request_target
check "another workflow on a schedule" "$refused" $repo $repo/.github/workflows/ci.yml@refs/heads/main schedule
check "another workflow started by hand" "$refused" $repo $repo/.github/workflows/ci.yml@refs/heads/x workflow_dispatch
check "a longer file name" "$refused" $repo $repo/.github/workflows/netcheck-nightly.yml.yml@refs/heads/x schedule
check "another repo" "$refused" x/freenet-core x/freenet-core/.github/workflows/netcheck-nightly.yml@refs/heads/main schedule
check "an event that only starts like one" "$refused" $repo $nightly@refs/heads/main schedule_x
check "no context at all" "$refused" "" "" ""

# Jobs that ask for this runner must be ones the hook lets through.
want=.github/workflows/netcheck-nightly.yml
got=$(cd ../.. && grep -rlE '^[^#]*runs-on:.*self-hosted' .github/workflows | sort | paste -sd ' ')
if [[ $got == "$want" ]]; then
    echo "ok - only the nightly asks for this runner"
else
    echo "FAIL - only the nightly asks for this runner: $got"
    fails=$((fails + 1))
fi

((fails == 0)) || { echo "$fails failed"; exit 1; }
