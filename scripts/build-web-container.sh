#!/usr/bin/env bash
# Build the shared web container contract (contracts/web-container) and copy it to
# crates/fdev/resources/web_container.wasm, or with --check, fail if the committed
# file is not what the source builds to.
#
# The WASM decides the address of every site, so never replace the committed file
# after a release has shipped it. See contracts/web-container/README.md.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
committed="$root/crates/fdev/resources/web_container.wasm"
target="${CARGO_TARGET_DIR:-$root/contracts/web-container/target}/web-container"
cargo_home="${CARGO_HOME:-$HOME/.cargo}"

case "${1:-}" in
    "" | --check) ;;
    *) echo "usage: $0 [--check]" >&2; exit 2 ;;
esac

# Panic messages hold source paths. Without the remapping, every machine would
# build different bytes.
cd "$root/contracts/web-container"
env -u RUSTFLAGS \
    CARGO_TARGET_DIR="$target" \
    CARGO_ENCODED_RUSTFLAGS="--remap-path-prefix=$cargo_home=/cargo"$'\x1f'"--remap-path-prefix=$root=/src" \
    cargo build --locked --release --target wasm32-unknown-unknown
built="$target/wasm32-unknown-unknown/release/freenet_web_container.wasm"

if [[ "${1:-}" == "--check" ]]; then
    if ! cmp "$built" "$committed"; then
        echo "The committed web_container.wasm is not what contracts/web-container builds to." >&2
        echo "If a release has already shipped it, undo the source change: a new WASM moves" >&2
        echo "every site to a new address. Otherwise run scripts/build-web-container.sh." >&2
        exit 1
    fi
    echo "web_container.wasm matches its source"
else
    cp "$built" "$committed"
    echo "wrote $committed ($(wc -c <"$committed") bytes)"
fi
