#!/usr/bin/env bash
# Fails when the installers served from freenet.org have fallen behind
# freenet-core main for longer than a grace period.
#
# freenet.org serves install.sh, install.ps1 and uninstall.sh from copies in
# the freenet/web repo (hugo-site/static/), synced by PR. When nobody syncs
# them, a merged installer fix never reaches `curl https://freenet.org/install.sh
# | sh`: on 2026-12-20 the served install.sh was five days and two fixes behind
# (the non-systemd and runit work, #6850 and #6865).
#
# For each file it downloads the live copy and finds the newest version of
# scripts/<file> in this repo's history with the same bytes. The copy is:
#   OK       equal to the version at REF;
#   PENDING  an older version, and the first commit after it is younger than
#            GRACE_SECS (time for the sync PR to land and deploy);
#   STALE    an older version, and that first commit is GRACE_SECS or older;
#   UNKNOWN  no version of the file at all (a hand edit, a truncated deploy);
#   FETCH-FAILED  not served.
# Exit 0 when every file is OK or PENDING, 1 otherwise, 2 on bad usage.
#
# Usage: scripts/check-website-installers.sh [REPO_DIR]
#   REPO_DIR          freenet-core checkout with history of scripts/ (default:
#                     this script's repo). A shallow clone makes every older
#                     version look UNKNOWN.
#   SITE_BASE_URL     default https://freenet.org (file:// works, for tests)
#   INSTALLER_FILES   default "install.sh install.ps1 uninstall.sh"
#   GRACE_SECS        default 86400
#   REF               default HEAD
#   NOW_EPOCH         default the current time (tests pin it)
#
# Run daily by .github/workflows/website-installers.yml; tested by
# scripts/check-website-installers_test.sh.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${1:-$HERE/..}"
SITE_BASE_URL="${SITE_BASE_URL:-https://freenet.org}"
INSTALLER_FILES="${INSTALLER_FILES:-install.sh install.ps1 uninstall.sh}"
GRACE_SECS="${GRACE_SECS:-86400}"
REF="${REF:-HEAD}"
NOW_EPOCH="${NOW_EPOCH:-$(date +%s)}"

for v in GRACE_SECS NOW_EPOCH; do
  if ! [[ "${!v}" =~ ^[0-9]+$ ]]; then
    echo "usage error: $v must be a whole number of seconds, got '${!v}'" >&2
    exit 2
  fi
done
if ! git -C "$REPO" rev-parse --verify --quiet "$REF^{commit}" >/dev/null; then
  echo "usage error: $REPO is not a git checkout with $REF" >&2
  exit 2
fi

tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
failed=0

hours() { echo "$(( $1 / 3600 ))h"; }
utc() { date -u -d "@$1" +%Y-%m-%dT%H:%MZ 2>/dev/null || echo "@$1"; }

check_file() {
  local f=$1 path="scripts/$1" url="$SITE_BASE_URL/$1" live="$tmp/$1"
  if ! curl -sfL --max-time 60 --retry 3 -o "$live" "$url"; then
    echo "FETCH-FAILED: $f is not served at $url"
    return 1
  fi
  local live_blob head_blob
  live_blob="$(git -C "$REPO" hash-object "$live")"
  head_blob="$(git -C "$REPO" rev-parse --verify --quiet "$REF:$path")" || head_blob=""
  if [ -z "$head_blob" ]; then
    echo "UNKNOWN: $f is served at $url but $path does not exist at $REF"
    return 1
  fi
  if [ "$live_blob" = "$head_blob" ]; then
    echo "OK: $f at $url matches $path at $REF"
    return 0
  fi
  # Walk the file's history newest first. `next_*` is the commit just after
  # the one being examined, so when the served bytes match commit C, next_*
  # is the first commit the site is missing: the drift started there.
  local c ct blob lag msg next_c="" next_ct=""
  while read -r c ct; do
    blob="$(git -C "$REPO" rev-parse --verify --quiet "$c:$path")" || blob=""
    if [ -n "$blob" ] && [ "$blob" = "$live_blob" ]; then
      lag=$(( NOW_EPOCH - next_ct ))
      msg="$f at $url is ${c:0:9} ($(utc "$ct")); $path changed at ${next_c:0:9} ($(utc "$next_ct")), $(hours "$lag") ago"
      if [ "$lag" -lt "$GRACE_SECS" ]; then
        echo "PENDING: $msg, within the $(hours "$GRACE_SECS") grace period"
        return 0
      fi
      echo "STALE: $msg; sync hugo-site/static/$f in freenet/web from $path"
      return 1
    fi
    next_c=$c; next_ct=$ct
  done < <(git -C "$REPO" log --format='%H %ct' "$REF" -- "$path")
  echo "UNKNOWN: $f at $url matches no version of $path on $REF"
  return 1
}

for f in $INSTALLER_FILES; do
  check_file "$f" || failed=1
done
exit "$failed"
