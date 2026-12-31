# CI jobs on our own machine

Some heavy jobs of pull requests run on Vega, a server of the project, instead
of a paid runner. Each job gets a fresh virtual machine that is thrown away
after it.

| Part | Runs on | Does |
| --- | --- | --- |
| `vega-ci-vm` | Vega, root | Starts one VM for one job, keeps or drops its cache, builds the image |
| `firewall.nft` | Vega | Lets the VMs reach the public internet and nothing of ours |
| `guest/` | in the VM | Image setup, the job runner, the check that refuses forks |
| `dispatch/vega-ci-dispatch` | nova | Holds the GitHub credentials, feeds single-use runner configs to Vega |
| `../ci_pick_runner.sh` | GitHub | Chooses Vega or the paid runner for each pull request |

## What happens when something breaks

- Vega or the dispatcher stops: the variable `VEGA_CI` is no longer updated, and
  after 5 minutes new jobs take the paid runner.
- All VMs are busy: the job takes the paid runner. Nothing reserves a VM, so
  pull requests that arrive within about a minute can choose the same one,
  and then they wait for each other.
- A job has waited 20 minutes for Vega: the dispatcher cancels that run and
  starts it again, and it chooses anew. It does this twice at most.
- The dispatcher stops while a job waits: a VM that is already up still takes one
  job. Any other waiting run must be started again by hand.

To turn it off, on nova, in this order:

    systemctl --user disable --now vega-ci-heartbeat
    gh variable delete VEGA_CI --repo freenet/freenet-core
    systemctl --user disable --now vega-ci-slot@{1..3} vega-ci-warm.timer vega-ci-image.timer

If `journalctl --user -u vega-ci-heartbeat` ends with a run that was being started
again, check on GitHub that it did. Then, on Vega, `vega-ci-vm list`, and `vega-ci-vm stop NAME` for each idle VM.

## Who may run code there

Pull requests from forks never do. `ci_pick_runner.sh` sends them elsewhere, and
as a fork can edit that, `guest/job-started.sh` switches the VM off before the
first step of such a job. GitHub then reports a lost runner. The repo setting
that outside contributors need approval for each run is a third barrier.

Jobs read a build cache that only `vega-ci-dispatch warm` writes, from main.

## Install

On Vega, as root, from a copy of this directory: `./install-host.sh`, then
`vega-ci-vm build-image`. On nova: `dispatch/install.sh`, then

    systemctl --user enable --now vega-ci-heartbeat vega-ci-warm.timer \
        vega-ci-image.timer vega-ci-slot@1

Two VMs use up to 60 GiB. More slots (`vega-ci-slot@2`, `@3`) need that much
memory free on the host, and a higher `MemoryMax` in `ci.slice`.

To try something in a VM without GitHub, give `vega-ci-vm run NAME` a script that
starts with `#!`. Its output is in `/var/lib/vega-ci/run/NAME/console.log`.
