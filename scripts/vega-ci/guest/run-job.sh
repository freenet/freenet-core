#!/usr/bin/env bash
# In the VM, as root: attach the build cache, run one job, shut down.
set -euo pipefail

say() { echo "vega-ci: $*" > /dev/ttyS0; }

# The second disk is the shared build cache (this VM's own copy of it).
cache=/dev/disk/by-id/virtio-vega-ci-cache
blkid "$cache" > /dev/null || mkfs.ext4 -q -L ci-cache "$cache"
install -d /cache
mount -o noatime "$cache" /cache
install -d -o runner -g runner /cache/sccache /cache/cargo-registry

jit=$(tr -d '\0\n' < /dev/disk/by-id/virtio-vega-ci-jit)
as_runner() { runuser -u runner -- env HOME=/home/runner USER=runner PATH="$(< /home/runner/actions-runner/.path)" "$@"; }
rc=0
if [[ $(head -c 2 /dev/disk/by-id/virtio-vega-ci-jit) == '#!' ]]; then
    # Not a runner config but a script: a way to try the VM without GitHub.
    say 'running a script'
    tr -d '\0' < /dev/disk/by-id/virtio-vega-ci-jit > /home/runner/script
    chmod 0755 /home/runner/script
    cd /home/runner
    as_runner ./script > /dev/ttyS0 2>&1 || rc=$?
else
    say 'waiting for a job'
    cd /home/runner/actions-runner
    as_runner ./run.sh --jitconfig "$jit" || rc=$?
fi
say "exited $rc"

as_runner sccache --stop-server > /dev/ttyS0 2>&1 || true
sync
fuser -km /cache || true
umount /cache && say 'clean shutdown'
