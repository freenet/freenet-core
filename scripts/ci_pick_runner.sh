#!/usr/bin/env bash
# Decides whether a heavy CI job runs on our own machine (label `vega`) or on the
# paid runner. Prints `simulation=vega` for the former and `simulation=` for the
# latter, in the form of $GITHUB_OUTPUT.
#
# Every doubt means the paid runner: no news from our machine for some minutes,
# no free VM, a value that does not parse. A dead machine must not block merges.
#
# Env: VEGA_CI     repo variable, "<unix time> <idle VMs>", written every 2 minutes
#                  by scripts/vega-ci/dispatch/vega-ci-dispatch
#      EVENT_NAME  github.event_name
#      HEAD_REPO   github.event.pull_request.head.repo.full_name
#      REPO        github.repository
set -euo pipefail

MAX_AGE_SECS=300
now=${NOW:-$(date +%s)}

paid() { echo "paid runner: $1" >&2; echo 'simulation='; exit 0; }

# Release gates stay where they are until Vega has a record.
[[ ${EVENT_NAME:-} == pull_request ]] || paid "not a pull request"
# Code from forks never runs on our machine (which also refuses it by itself,
# see scripts/vega-ci/guest/job-started.sh).
[[ -n ${HEAD_REPO:-} && $HEAD_REPO == "${REPO:-}" ]] || paid "the pull request is from a fork"
[[ ${VEGA_CI:-} =~ ^([0-9]{10})\ ([0-9]{1,3})$ ]] || paid "no status from Vega"
beat=${BASH_REMATCH[1]} idle=${BASH_REMATCH[2]}
age=$((now - beat))
# A date in the future is a wrong clock, and would never grow old.
((age <= MAX_AGE_SECS && age >= -60)) || paid "the last sign of Vega is $age seconds old"
((10#$idle > 0)) || paid "Vega has no free VM"

echo "Vega: $idle free" >&2
echo 'simulation=vega'
