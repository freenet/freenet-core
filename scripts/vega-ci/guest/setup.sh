#!/usr/bin/env bash
# Turns a stock Ubuntu cloud image into the CI image. Runs once, inside the VM
# that `vega-ci-vm build-image` boots; its output is that VM's console log.
set -euxo pipefail
export DEBIAN_FRONTEND=noninteractive HOME=/root

# archive.ubuntu.com is slow or stalls from some networks. apt tries these in
# order of priority, for this script and for the jobs (hosted runners have the
# same file). The packages are signed, so a mirror cannot change them.
printf '%s\t%s\n' http://mirrors.xmission.com/ubuntu/ priority:1 \
    http://mirrors.kernel.org/ubuntu/ priority:2 \
    http://archive.ubuntu.com/ubuntu/ priority:3 > /etc/apt/apt-mirrors.txt
sed -i 's|http://archive.ubuntu.com/ubuntu/\?|mirror+file:/etc/apt/apt-mirrors.txt|' \
    /etc/apt/sources.list.d/ubuntu.sources
grep -q mirror+file /etc/apt/sources.list.d/ubuntu.sources
printf 'Acquire::Retries "5";\nAcquire::http::Timeout "20";\n' > /etc/apt/apt.conf.d/80-vega-ci

apt-get -q update
apt-get -q -y upgrade
# What the hosted runners have and our jobs use without installing it.
apt-get -q install -y build-essential clang lld cmake pkg-config libssl-dev protobuf-compiler \
    git git-lfs curl wget jq zip unzip xz-utils zstd python3 python3-pip python3-venv \
    mold docker.io docker-buildx docker-compose-v2 gh nodejs npm shellcheck rsync file

# Background work that would compete with the job's tests.
systemctl disable --now unattended-upgrades apt-daily.timer apt-daily-upgrade.timer \
    man-db.timer motd-news.timer fstrim.timer || true
systemctl mask snapd.service snapd.socket || true

useradd --create-home --shell /bin/bash --groups docker,sudo runner
echo 'runner ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/runner
chmod 0440 /etc/sudoers.d/runner

fetch() { # fetch REPO TAG ASSET FILE: a release asset, checked against GitHub's digest
    local digest
    digest=$(curl -fsSL --retry 5 "https://api.github.com/repos/$1/releases/tags/$2" |
        jq -r --arg name "$3" '.assets[] | select(.name == $name) | .digest')
    [[ $digest == sha256:* ]]
    curl -fsSL --retry 5 -o "$4" "https://github.com/$1/releases/download/$2/$3"
    echo "${digest#sha256:}  $4" | sha256sum --check
}

fetch actions/runner v@RUNNER_VERSION@ actions-runner-linux-x64-@RUNNER_VERSION@.tar.gz /tmp/runner.tgz
install -d -o runner -g runner /home/runner/actions-runner
runuser -u runner -- tar xzf /tmp/runner.tgz -C /home/runner/actions-runner
/home/runner/actions-runner/bin/installdependencies.sh

dir=sccache-v@SCCACHE_VERSION@-x86_64-unknown-linux-musl
fetch mozilla/sccache v@SCCACHE_VERSION@ $dir.tar.gz /tmp/sccache.tgz
tar xzf /tmp/sccache.tgz -C /tmp
install -m 0755 /tmp/$dir/sccache /usr/local/bin/sccache

# The compiler cache is set up in config files and not through RUSTC_WRAPPER:
# rust-cache hashes every RUST* variable into its key.
install -d /home/runner/.cargo /home/runner/.config/sccache
printf '[build]\nrustc-wrapper = "/usr/local/bin/sccache"\n' > /home/runner/.cargo/config.toml
printf '[cache.disk]\ndir = "/cache/sccache"\nsize = 42949672960\n' > /home/runner/.config/sccache/config
ln -s /cache/cargo-registry /home/runner/.cargo/registry
chown -R runner:runner /home/runner
curl -fsSL --retry 5 https://sh.rustup.rs -o /tmp/rustup.sh
runuser -u runner -- env HOME=/home/runner sh /tmp/rustup.sh -y --profile minimal --default-toolchain none

# GitHub's runner adds these to the environment of every job.
echo 'ACTIONS_RUNNER_HOOK_JOB_STARTED=/opt/vega-ci/job-started.sh' >> /home/runner/actions-runner/.env
echo 'ImageOS=ubuntu24' >> /home/runner/actions-runner/.env
echo "/home/runner/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" > /home/runner/actions-runner/.path

cat > /etc/systemd/system/vega-ci-job.service <<'UNIT'
[Unit]
Description=Run one GitHub Actions job, then power off
After=network-online.target docker.service
Wants=network-online.target docker.service
ConditionPathExists=/dev/disk/by-id/virtio-vega-ci-jit

[Service]
Type=exec
# When a compiler runs out of memory, its job fails and says so. The default
# would stop the runner as well, and GitHub would wait for it.
OOMPolicy=continue
ExecStart=/opt/vega-ci/run-job.sh
ExecStopPost=/usr/bin/systemctl --no-block poweroff

[Install]
WantedBy=multi-user.target
UNIT
systemctl enable vega-ci-job.service

# For short peaks: the builds are close to the memory of the VM.
fallocate -l 16G /swapfile
chmod 0600 /swapfile
mkswap /swapfile
echo '/swapfile none swap sw 0 0' >> /etc/fstab

sed -i 's/GRUB_TIMEOUT=.*/GRUB_TIMEOUT=0/' /etc/default/grub
update-grub
touch /etc/cloud/cloud-init.disabled
rm -rf /tmp/* /root/setup.sh
apt-get clean
sync
echo 'vega-ci: image ready'
