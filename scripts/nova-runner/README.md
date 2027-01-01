# The self-hosted runner on nova

nova's runner exists for the `put` and `publish` jobs of `netcheck-nightly.yml`,
which need the gateway's loopback (see `crates/netcheck/README.md`).
`job-started.sh` runs before the first step of every job there and ends any other
job. GitHub shows such a job as failed, with no steps and no log. The name of the
job is in the service's journal on nova.

The hook accepts the nightly from any branch, so that a change to it can be tried
before merging. Whoever may push a branch here may therefore run code on nova.

Install, or update after a change here, on nova while no job runs:

    sudo install -D -o root -g root -m 755 scripts/nova-runner/job-started.sh \
        /opt/nova-runner/job-started.sh

The service gets it from a systemd drop-in,
`/etc/systemd/system/actions.runner.freenet-freenet-core.nova-runner.service.d/60-job-started.conf`:

    [Service]
    Environment=ACTIONS_RUNNER_HOOK_JOB_STARTED=/opt/nova-runner/job-started.sh

then `sudo systemctl daemon-reload` and a restart of the service. A line with the
same name in the runner's `.env` file would win over the drop-in, so leave it out
there. Keep the script for as long as the setting exists: if the file is missing,
the runner only fails the hook, and steps with `if: always()` still run.

To give this runner another job, change `job-started.sh` and its test, and
install it before the workflow change is merged.
