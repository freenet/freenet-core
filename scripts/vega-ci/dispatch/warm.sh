#!/usr/bin/env bash
# Runs in a CI VM, started by `vega-ci-dispatch warm`: builds what the CI jobs
# build, from main, so that the next jobs find it in the compiler cache. The
# flags copy the build steps in ci.yml. If they drift apart, jobs get slower and
# nothing breaks.
set -euxo pipefail
# The path of a real job: the compiler cache tells crates of the repo apart by it.
dir=$HOME/actions-runner/_work/freenet-core/freenet-core
mkdir -p "$(dirname "$dir")"
git clone -q --depth 1 https://github.com/freenet/freenet-core "$dir"
cd "$dir"
sudo apt-get -q update
sudo apt-get -q install -y mold
toolchain=$(python3 -c '
import yaml
steps = yaml.safe_load(open(".github/workflows/ci.yml"))["jobs"]["test_simulation"]["steps"]
print(next(s["with"]["toolchain"] for s in steps if "rust-toolchain" in s.get("uses", "")))')
rustup toolchain install "$toolchain" --profile minimal
rustup default "$toolchain"
curl -fsSL --retry 5 https://get.nexte.st/latest/linux | tar xz -C "$HOME/.cargo/bin"

export CARGO_INCREMENTAL=0 RUST_MIN_STACK=268435456
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=clang
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS='-C link-arg=-fuse-ld=mold'
# Simulation
cargo nextest run -p freenet --locked --no-run --lib --test simulation_integration \
    --test simulation_smoke --test streaming_e2e --test state_verification \
    --features simulation_tests,testing --profile ci
cargo build -p fdev --release --locked
sccache --show-stats
