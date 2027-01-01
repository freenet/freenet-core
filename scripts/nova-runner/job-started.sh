#!/usr/bin/env bash
# The self-hosted runner on nova calls this before the first step of each job.
# It takes the nightly netcheck and nothing else. A workflow can name any
# runner it likes, so the rule is enforced here, on the machine.
#
# GitHub's server sets these variables. The runner does not pass a workflow's
# own `env:` to this hook.
#
# Refusing means killing the parent, the Runner.Worker process that would run
# the steps. A failed hook is not enough: the worker marks the job as failed and
# still runs its steps with `if: always()`. The listener stays up, reports the
# job as failed and waits for the next one.
set +e # the runner starts this with `bash -e`, and refusing must not end early

workflow=freenet/freenet-core/.github/workflows/netcheck-nightly.yml

if [[ ${GITHUB_REPOSITORY-} == freenet/freenet-core &&
    ${GITHUB_WORKFLOW_REF-} == "$workflow"@* &&
    ${GITHUB_EVENT_NAME-} =~ ^(schedule|workflow_dispatch)$ ]]; then
    exit 0
fi

echo "::error::This runner only takes the nightly netcheck."
while kill -KILL "$PPID" 2> /dev/null; do
    sleep 0.1
done
exit 1
