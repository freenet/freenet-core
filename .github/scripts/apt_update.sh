#!/usr/bin/env bash
# `apt-get update` for CI, without Microsoft's package sources.
#
# The runner images list packages.microsoft.com, and when it answers 403 the
# whole update fails, although nothing CI installs comes from there. That failed
# 2 of 498 NAT Validation trial runs in Dec 2026.
#
# Used by the workflows with apt steps that gate a merge or a release.
# scripts/ci_apt_update_test.sh lists them and keeps it that way.
#
# Usage: bash .github/scripts/apt_update.sh [sources dir]

set -euo pipefail

SOURCES_DIR="${1:-/etc/apt/sources.list.d}"

# No match and no such directory are both fine: there is nothing to remove.
{ grep -rlZ packages.microsoft.com "$SOURCES_DIR" || true; } | xargs -0r sudo rm -f
sudo apt-get update
