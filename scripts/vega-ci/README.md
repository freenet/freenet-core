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
- All VMs are busy: the job takes the paid runner.
- A job was already waiting for Vega: after 10 minutes without any VM online, the
  dispatcher starts that run again, which chooses anew. If the dispatcher itself
  is down, start the run again by hand.
- Turn it off: `systemctl --user stop 'vega-ci-*'` on nova.

## Who may run code there

Pull requests from forks never do. `ci_pick_runner.sh` sends them elsewhere, and
as a fork can edit that, `guest/job-started.sh` refuses the job inside the VM
before its first step.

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
