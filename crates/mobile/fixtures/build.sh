#!/usr/bin/env bash
# Rebuild backend-conformance.wasm and record which source it was built from.
# Run it after changing tests/test-contract-backend-conformance.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
source="$here/../../../tests/test-contract-backend-conformance"
cargo_home="${CARGO_HOME:-$HOME/.cargo}"
rustup_home="${RUSTUP_HOME:-$HOME/.rustup}"
target_dir="$(mktemp -d)"
trap 'rm -rf "$target_dir"' EXIT

# Panic messages hold source paths. Leave out where this computer keeps them.
RUSTFLAGS="--remap-path-prefix=$cargo_home=cargo --remap-path-prefix=$rustup_home=rustup" \
  cargo build --locked --release --target wasm32-unknown-unknown \
  --manifest-path "$source/Cargo.toml" --target-dir "$target_dir"
cp "$target_dir/wasm32-unknown-unknown/release/test_contract_backend_conformance.wasm" \
  "$here/backend-conformance.wasm"
cat "$source/Cargo.toml" "$source/src/lib.rs" | openssl dgst -sha256 -r | cut -d' ' -f1 \
  > "$here/backend-conformance.source-sha256"
