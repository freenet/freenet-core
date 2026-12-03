#!/usr/bin/env bash
# Packages the downloaded build artifacts (./artifacts/...) into the release
# assets, REPRODUCIBLY: the same artifacts give byte-identical archives on
# every run. #6564 recovery signing depends on it: the offline signature
# covers the manifest the first pass uploaded, and the re-run rebuilds the
# manifest from the same artifacts and refuses to publish unless the two are
# identical (`release-sigset-gate.sh recovery-upload`).
#
# Usage: package-release-assets.sh <unix epoch>   (run in the workspace root)
set -euo pipefail
EPOCH="${1:?usage: $0 <unix epoch>}"
[[ "$EPOCH" =~ ^[0-9]+$ ]] || { echo "::error::package-release-assets: bad epoch '$EPOCH'" >&2; exit 2; }

# Archive members carry the file mtime, owner and order; pin all three, and
# keep gzip from recording a name or time.
find artifacts -exec touch -h -d "@$EPOCH" {} +
targz() { # <out> <dir> <member>
  tar --sort=name --mtime="@$EPOCH" --owner=0 --group=0 --numeric-owner \
    -cf - -C "$2" "$3" | gzip -n -9 > "$1"
}
targz freenet-x86_64-unknown-linux-musl.tar.gz artifacts/x86_64-linux-freenet freenet
targz fdev-x86_64-unknown-linux-musl.tar.gz artifacts/x86_64-linux-fdev fdev

targz freenet-aarch64-unknown-linux-musl.tar.gz artifacts/arm64-linux-freenet freenet
targz fdev-aarch64-unknown-linux-musl.tar.gz artifacts/arm64-linux-fdev fdev

targz freenet-aarch64-apple-darwin.tar.gz artifacts/arm64-macos-freenet freenet
targz fdev-aarch64-apple-darwin.tar.gz artifacts/arm64-macos-fdev fdev

targz freenet-x86_64-apple-darwin.tar.gz artifacts/x86_64-macos-freenet freenet
targz fdev-x86_64-apple-darwin.tar.gz artifacts/x86_64-macos-fdev fdev

# zip -X: no extra fields (uid/gid, extended timestamps). The DOS time comes
# from the pinned mtime; TZ=UTC so it does not depend on the runner's zone.
rm -f freenet-x86_64-pc-windows-msvc.zip fdev-x86_64-pc-windows-msvc.zip
(cd artifacts/x86_64-windows-freenet && TZ=UTC zip -X -q ../../freenet-x86_64-pc-windows-msvc.zip freenet.exe)
(cd artifacts/x86_64-windows-fdev && TZ=UTC zip -X -q ../../fdev-x86_64-pc-windows-msvc.zip fdev.exe)
cp artifacts/x86_64-windows-freenet/freenet.exe freenet.exe

cp artifacts/macos-dmg/Freenet-*.dmg .
cp artifacts/macos-dmg/Freenet-*.dmg Freenet.dmg

ls -lh *.tar.gz *.zip *.exe *.dmg
