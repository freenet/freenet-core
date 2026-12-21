#!/usr/bin/env bash
# Fails when the installers served from freenet.org have fallen behind the
# latest freenet-core release for longer than a grace period.
#
# freenet.org serves install.sh, install.ps1 and uninstall.sh from copies in
# the freenet/web repo (hugo-site/static/), synced by PR. When nobody syncs
# them, a released installer fix never reaches `curl https://freenet.org/install.sh
# | sh`: on 2026-12-20 the served install.sh was still the 2026-12-15 version,
# without the non-systemd and runit work (#6850, #6865).
#
# The reference is the latest release tag, not main: the installers download
# the latest release, and an installer change on main can depend on a binary
# that is not released yet (the runit instructions of #6865 need v0.2.179 or
# later). So the site should carry the latest release's copy.
#
# For each file it downloads the live copy and finds the newest version of
# scripts/<file> on the release's first-parent history with the same bytes
# (compared exactly: no line-ending normalisation). The copy is:
#   OK       equal to the version at REF;
#   AHEAD    a version from AHEAD_REF (main) newer than REF; passes with a
#            warning, since it may need a binary that is not released yet;
#   PENDING  an older version, and the first release that changed it is
#            younger than GRACE_SECS (time for the sync PR to land and deploy);
#   STALE    an older version, and that release is GRACE_SECS or older;
#   UNKNOWN  no version of the file at all (a hand edit, CRLF line endings, a
#            truncated deploy, an HTML error page);
#   FETCH-FAILED  not served.
# Exit 0 when every file is OK, AHEAD or PENDING; 1 otherwise; 2 on bad usage.
#
# A release's time is its tag's date (annotated tags: the tagger date). When no
# release tag contains the change (REF set to a branch), the time of the
# first-parent commit that brought it in is used instead.
#
# Usage: scripts/check-website-installers.sh [REPO_DIR]
#   REPO_DIR          freenet-core checkout with full history and tags
#                     (default: this script's repo). A shallow clone makes
#                     every older version look UNKNOWN.
#   REF               default: the highest vX.Y.Z tag (no pre-releases)
#   AHEAD_REF         default HEAD
#   SITE_BASE_URL     default https://freenet.org (file:// works, for tests)
#   INSTALLER_FILES   default "install.sh install.ps1 uninstall.sh"
#   GRACE_SECS        default 86400
#   NOW_EPOCH         default the current time (tests pin it)
#
# Run daily by .github/workflows/website-installers.yml; tested by
# scripts/check-website-installers_test.sh.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${1:-$HERE/..}"
SITE_BASE_URL="${SITE_BASE_URL:-https://freenet.org}"
SITE_BASE_URL="${SITE_BASE_URL%/}"
INSTALLER_FILES="${INSTALLER_FILES:-install.sh install.ps1 uninstall.sh}"
GRACE_SECS="${GRACE_SECS:-86400}"
NOW_EPOCH="${NOW_EPOCH:-$(date +%s)}"
AHEAD_REF="${AHEAD_REF:-HEAD}"
REF="${REF:-}"
RELEASE_TAG_RE='^v[0-9]+\.[0-9]+\.[0-9]+$'

usage_error() { echo "usage error: $*" >&2; exit 2; }

for v in GRACE_SECS NOW_EPOCH; do
  [[ "${!v}" =~ ^[0-9]+$ ]] || usage_error "$v must be a whole number of seconds, got '${!v}'"
done
GRACE_SECS=$((10#$GRACE_SECS)); NOW_EPOCH=$((10#$NOW_EPOCH))
read -ra FILES <<< "$INSTALLER_FILES"
[ "${#FILES[@]}" -gt 0 ] || usage_error "INSTALLER_FILES names no files"
git -C "$REPO" rev-parse --git-dir >/dev/null 2>&1 || usage_error "$REPO is not a git checkout"

# Stable release tags, oldest first.
release_tags() { git -C "$REPO" tag -l 'v[0-9]*' --sort=v:refname "$@" | grep -E "$RELEASE_TAG_RE"; }

if [ -z "$REF" ]; then
  REF="$(release_tags | tail -n 1)"
  [ -n "$REF" ] || usage_error "no vX.Y.Z release tag in $REPO (fetch tags, or set REF)"
fi
git -C "$REPO" rev-parse --verify --quiet "$REF^{commit}" >/dev/null || usage_error "$REF is not a commit in $REPO"
git -C "$REPO" rev-parse --verify --quiet "$AHEAD_REF^{commit}" >/dev/null || usage_error "$AHEAD_REF is not a commit in $REPO"

tmp="$(mktemp -d)" || exit 2
trap 'rm -rf "$tmp"' EXIT
failed=0

hours() { echo "$(( $1 / 3600 ))h"; }
utc() { date -u -d "@$1" +%Y-%m-%dT%H:%MZ 2>/dev/null || echo "@$1"; }

# The first release that shipped commit $1 and its time ("<name> <epoch>");
# without one, the commit itself.
shipped_in() {
  local tag
  tag="$(release_tags --contains "$1" | head -n 1)"
  if [ -n "$tag" ]; then
    echo "$tag $(git -C "$REPO" for-each-ref --format='%(creatordate:unix)' "refs/tags/$tag")"
  else
    echo "${1:0:9} $(git -C "$REPO" log -1 --format=%ct "$1")"
  fi
}

# Prints "<commit> <next commit>" for the newest first-parent version of $2
# on $1 whose blob is $3, where <next commit> is the commit after it that
# changed the file (empty when the match is the newest version).
find_version() {
  local ref=$1 path=$2 want=$3 c blob next=""
  while read -r c; do
    blob="$(git -C "$REPO" rev-parse --verify --quiet "$c:$path")" || blob=""
    if [ -n "$blob" ] && [ "$blob" = "$want" ]; then
      echo "$c $next"
      return 0
    fi
    next=$c
  done < <(git -C "$REPO" log --first-parent --format=%H "$ref" -- "$path")
  return 1
}

check_file() {
  local f=$1 path="scripts/$1" url="$SITE_BASE_URL/$1" live="$tmp/$1"
  if ! curl -sSfL --max-time 60 --retry 3 -o "$live" "$url"; then
    echo "FETCH-FAILED: $f is not served at $url"
    return 1
  fi
  # --no-filters: hash the served bytes as they are. Without it .gitattributes
  # (`*.sh text eol=lf`) strips CR first, and a CRLF copy that no shell can run
  # would pass as OK.
  local live_blob ref_blob found c next rel_name rel_ct lag msg
  live_blob="$(git -C "$REPO" hash-object --no-filters "$live")"
  ref_blob="$(git -C "$REPO" rev-parse --verify --quiet "$REF:$path")" || ref_blob=""
  if [ -n "$ref_blob" ] && [ "$live_blob" = "$ref_blob" ]; then
    echo "OK: $f at $url matches $path at $REF"
    return 0
  fi
  if found="$(find_version "$REF" "$path" "$live_blob")"; then
    read -r c next <<< "$found"
    # Cannot happen when REF has the file (its newest version is REF's own),
    # but never date a lag from nothing.
    if [ -z "$next" ]; then
      echo "UNKNOWN: $f at $url is ${c:0:9}, the newest $path on $REF, yet $REF has no such file"
      return 1
    fi
    read -r rel_name rel_ct <<< "$(shipped_in "$next")"
    lag=$(( NOW_EPOCH - rel_ct ))
    msg="$f at $url is ${c:0:9}; $path changed at ${next:0:9}, released in $rel_name ($(utc "$rel_ct")), $(hours "$lag") ago"
    if [ "$lag" -lt "$GRACE_SECS" ]; then
      echo "PENDING: $msg, within the $(hours "$GRACE_SECS") grace period"
      return 0
    fi
    echo "STALE: $msg; sync hugo-site/static/$f in freenet/web from $path at $REF"
    return 1
  fi
  if found="$(find_version "$AHEAD_REF" "$path" "$live_blob")"; then
    read -r c next <<< "$found"
    echo "AHEAD: $f at $url is ${c:0:9} from $AHEAD_REF, newer than $path at $REF; it may need a binary that is not released yet"
    return 0
  fi
  echo "UNKNOWN: $f at $url matches no version of $path on $REF or $AHEAD_REF"
  return 1
}

for f in "${FILES[@]}"; do
  check_file "$f" || failed=1
done
exit "$failed"
