#!/usr/bin/env bash
# The runner calls this before the first step of a job; failing it fails the job.
# Pull requests from forks never run on our own hardware. ci.yml sends them to
# hosted runners, but a fork can edit ci.yml in its pull request, so the rule is
# enforced here, where the pull request has no say.
set -euo pipefail

head=$(jq -r 'if .pull_request then (.pull_request.head.repo.full_name // "deleted fork") else empty end' "$GITHUB_EVENT_PATH")
if [[ -n $head && $head != "$GITHUB_REPOSITORY" ]]; then
    echo "::error::This runner does not take pull requests from forks ($head)."
    exit 1
fi
