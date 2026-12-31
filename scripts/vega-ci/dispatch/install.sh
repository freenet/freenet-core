#!/usr/bin/env bash
# Install or update the dispatcher for the current user, who needs `gh` with
# admin rights on the repo and ssh to the CI host. Starts nothing: see README.md.
set -euo pipefail
cd "$(dirname "$0")"
lib=$HOME/.local/lib/vega-ci units=$HOME/.config/systemd/user
mkdir -p "$lib" "$units"
install -m 0755 vega-ci-dispatch warm.sh "$lib/"
install -m 0644 ./*.service ./*.timer "$units/"
systemctl --user daemon-reload
