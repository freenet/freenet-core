#!/usr/bin/env bash
# Fail if a packaged .crate is over crates.io's upload limit, warn when it is
# close. `cargo publish --dry-run` does NOT check the registry's limit, so
# freenet 0.2.172 passed the dry run and was then refused with
# "413 Payload Too Large: max upload size is: 10485760".
#
# Usage: check_crate_size.sh [package-dir ...]
#   Each argument is a directory searched for *.crate files. The default is
#   both target/package (where `cargo package` writes the crate) and
#   target/package/tmp-crate (where `cargo publish --dry-run` writes it in
#   cargo 1.95; the 0.2.172 release found no crate in target/package alone).
#   cargo does not document either location: if it moves the crate again this
#   script fails with "no .crate file found", on PRs first (ci.yml runs the
#   release's `cargo publish --dry-run`; check_crate_size_test.sh pins that).
#   CARGO_TARGET_DIR is honoured for the default.
#
# Environment: CRATE_SIZE_LIMIT (default 10485760), CRATE_SIZE_WARN (default 9 MiB).
set -euo pipefail

LIMIT="${CRATE_SIZE_LIMIT:-10485760}"
WARN="${CRATE_SIZE_WARN:-9437184}"

if [[ $# -eq 0 ]]; then
    pkg="${CARGO_TARGET_DIR:-target}/package"
    set -- "$pkg" "$pkg/tmp-crate"
fi

found=0
failed=0
for dir in "$@"; do
    for crate in "$dir"/*.crate; do
        [[ -f "$crate" ]] || continue
        found=$((found + 1))
        size=$(wc -c < "$crate")
        name=$(basename "$crate")
        if (( size > LIMIT )); then
            echo "::error::$name is $size bytes, over crates.io's upload limit of $LIMIT bytes" >&2
            failed=1
        elif (( size > WARN )); then
            echo "::warning::$name is $size bytes, within $((LIMIT - size)) bytes of crates.io's upload limit of $LIMIT; exclude more files in Cargo.toml before it blocks a release" >&2
            echo "ok: $name $size bytes (warning: close to the limit)"
        else
            echo "ok: $name $size bytes (limit $LIMIT)"
        fi
    done
done

if (( found == 0 )); then
    echo "::error::no .crate file found in: $*" >&2
    exit 1
fi
exit "$failed"
