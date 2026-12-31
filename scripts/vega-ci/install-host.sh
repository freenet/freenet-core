#!/usr/bin/env bash
# Install or update the CI host side. Run as root on the CI host, from a copy of
# this directory. Safe to run again; running VMs are not touched.
set -euo pipefail
cd "$(dirname "$0")"

# A fixed ID, because the host reserves the lower ones for accounts copied from
# another server.
getent group ci-vm > /dev/null || groupadd --gid 1101 ci-vm
getent passwd ci-vm > /dev/null ||
    useradd --uid 1101 --gid ci-vm --no-create-home --home-dir /var/lib/vega-ci \
        --shell /usr/sbin/nologin ci-vm
install -d -m 0755 /usr/local/lib/vega-ci /usr/local/lib/vega-ci/guest
install -d -o root -g ci-vm -m 0750 /var/lib/vega-ci /var/lib/vega-ci/images /var/lib/vega-ci/cache /var/lib/vega-ci/run
install -m 0755 vega-ci-vm /usr/local/sbin/vega-ci-vm
install -m 0644 firewall.nft /usr/local/lib/vega-ci/
install -m 0644 guest/* /usr/local/lib/vega-ci/guest/
install -m 0644 ci.slice vega-ci-firewall.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --quiet vega-ci-firewall.service
systemctl restart vega-ci-firewall.service
