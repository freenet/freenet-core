#!/usr/bin/env bash
# The runner calls this before the first step of a job. Pull requests from forks
# never run on our own hardware. ci.yml sends them to hosted runners, but a fork
# can edit ci.yml in its pull request, so the rule is enforced here, where the
# pull request has no say.
#
# Refusing means switching the VM off. A failed hook is not enough: the runner
# marks the job as failed and still runs its steps with `if: always()`.
set -uo pipefail
set +e # the runner starts this with `bash -e`, and refuse() must not end early

refuse() {
    echo "::error::This runner does not take $1."
    while true; do
        sudo systemctl poweroff --force --force
        sleep 1
    done
}

head=$(jq -er 'if .pull_request then (.pull_request.head.repo.full_name // "a deleted fork") else "none" end' \
    "$GITHUB_EVENT_PATH") || refuse "jobs without a readable event"
[[ $head == none || $head == "$GITHUB_REPOSITORY" ]] || refuse "pull requests from forks ($head)"
