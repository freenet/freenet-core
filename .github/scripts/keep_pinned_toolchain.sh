#!/usr/bin/env bash
# Uninstall every Rust toolchain except the one this repo pins, so that
# Swatinem/rust-cache computes the same key on every runner image.
#
# rust-cache hashes all installed toolchains into its key and has no option to
# leave the unused ones out (checked at v2.9.3). Ubicloud had three images in
# use on 2026-12-29, preinstalled with Rust 1.100.0, 1.100.1 and 1.101.0, so a
# job found the entry written on main only if it landed on an image like the
# writer's, and otherwise built cold.
#
# Run it after the toolchain is installed and before rust-cache.
# check_cache_warm_parity.py (Rule Lint) enforces that.
#
# A failure here only risks a cache miss, so it warns instead of failing the job.

set -euo pipefail

give_up() {
    echo "::warning::$1, so this job may miss the Rust cache"
    exit 0
}

# Both commands print the toolchain's name first, then notes about it.
active=$(rustup show active-toolchain | awk 'NR == 1 { print $1 }') || active=""
[[ -n "$active" ]] || give_up "Could not tell which Rust toolchain is active"
installed=$(rustup toolchain list | awk '{ print $1 }') \
    || give_up "Could not list the installed Rust toolchains"

for toolchain in $installed; do
    [[ "$toolchain" == "$active" ]] || rustup toolchain uninstall "$toolchain" \
        || give_up "Could not uninstall Rust toolchain $toolchain"
done
