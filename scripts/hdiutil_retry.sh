#!/usr/bin/env bash
# Retry hdiutil on hosted macOS runners, where it now and then fails with
# "Resource busy". Meant to be sourced, by scripts/macos-url-scheme-e2e.sh.

# The disks attached from images in <dir>, one /dev/diskN per line. hdiutil
# prints resolved paths (/private/var for /var), so only the last part of <dir>
# is compared: it must be unique, as from mktemp -d.
disks_attached_from() { # <dir>
    hdiutil info | awk -v dir="/$(basename "$1")/" '
        /^image-path/ { ours = index($0, dir) }
        # The whole disk comes first, then its partitions.
        ours && $1 ~ /^\/dev\/disk/ { print $1; ours = 0 }'
}

# Run hdiutil up to 10 times. Every failure is printed, and the state of all
# disk images after the last one. An image in <dir> that a failed try left
# attached is detached, or it could make every later try fail too.
hdiutil_retry() { # <dir> <hdiutil arguments...>
    local dir="$1" try output disk left
    shift
    for try in 1 2 3 4 5 6 7 8 9 10; do
        output="$(hdiutil "$@" 2>&1)" && return 0
        echo "hdiutil $1 failed (try $try of 10): $output" >&2
        for disk in $(disks_attached_from "$dir"); do
            echo "detaching $disk, left attached" >&2
            hdiutil detach -force "$disk" >&2 || true
        done
        # Detaching by disk may have done what was asked.
        if [[ "$1" == detach ]] && left="$(disks_attached_from "$dir")" && [[ -z "$left" ]]; then
            return 0
        fi
        sleep 1
    done
    echo "--- hdiutil info ---" >&2
    hdiutil info >&2 || true
    return 1
}
