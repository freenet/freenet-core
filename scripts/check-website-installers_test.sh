#!/usr/bin/env bash
# Tests scripts/check-website-installers.sh: the daily guard that the copies of
# the installers served from freenet.org (mirrored by hand into freenet/web)
# have not fallen behind the latest freenet-core release.
#
# WHY: on 2026-12-20 https://freenet.org/install.sh was still the 2026-12-15
# version, so the non-systemd fixes (#6850, #6865) never reached anyone
# running `curl https://freenet.org/install.sh | sh`, and nothing noticed.
#
# Each case builds a throwaway git repo whose commits and release tags have
# fixed dates, serves a "live" directory over file://, and pins NOW_EPOCH, so
# the result depends only on the fixture.
#
# Run manually: bash scripts/check-website-installers_test.sh
# Also wired into CI (the Fmt job in .github/workflows/ci.yml).
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="$HERE/check-website-installers.sh"
pass=0; failn=0
ok()  { echo "ok - $1"; pass=$((pass + 1)); }
bad() { echo "not ok - $1"; failn=$((failn + 1)); }

tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
DAY=86400
T0=1765000000            # first commit
NOW=$((T0 + 10 * DAY))   # the check runs ten days later

g() { local r=$1; shift; git -C "$r" -c user.name=t -c user.email=t@t "$@"; }
# at <epoch> <cmd...>: run with both git dates pinned
at() { local t=$1; shift; GIT_AUTHOR_DATE="@$t +0000" GIT_COMMITTER_DATE="@$t +0000" "$@"; }
# commit <repo> <epoch> <file> <content>
commit() {
  mkdir -p "$1/scripts"
  printf '%s\n' "$4" > "$1/scripts/$3"
  g "$1" add "scripts/$3"
  at "$2" g "$1" commit -q -m "$3 at $2"
}
# release <repo> <epoch> <tag>: an annotated release tag on HEAD
release() { at "$2" g "$1" tag -a "$3" -m "release $3"; }
# serve <dir> <file> <content>: what freenet.org would return
serve() { mkdir -p "$1"; printf '%s\n' "$3" > "$1/$2"; }
# expect <want rc> <repo> <site dir> <name> <fragment> [extra env...]
# REF is left to the script's default (the latest release tag) unless given.
expect() {
  local want=$1 repo=$2 site=$3 name=$4 frag=$5; shift 5
  local out rc=0
  out="$(env -u REF -u AHEAD_REF SITE_BASE_URL="file://$site" INSTALLER_FILES="install.sh" \
    NOW_EPOCH="$NOW" "$@" bash "$SCRIPT" "$repo" 2>&1)" || rc=$?
  if [ "$rc" -eq "$want" ] && [[ "$out" == *"$frag"* ]]; then ok "$name"
  else bad "$name (rc=$rc, want $want, want output containing '$frag'): $out"; fi
}

# The release history every main case uses, shaped like freenet-core's: a
# release tag sits on a version-bump commit that branches off main and never
# joins it, and versions must sort numerically (v0.10.0 > v0.9.0).
#   T0     install.sh v1, uninstall.sh u1          tag v0.9.0 at T0
#   T0+2d  install.sh v2
#   T0+4d  an unrelated commit, the branch point
#     T0+4.5d  bump commit off main                tag v0.10.0 at T0+5d
# The tag is dated half a day after the commit it tags, so a lag dated from
# the tagged commit (132h) cannot pass for one dated from the tag (120h).
#   T0+9d  install.sh v3 (main, unreleased)        tag v0.10.1-rc1 at T0+9d
repo="$tmp/repo"; git init -q -b main "$repo"
printf '*.sh text eol=lf\n' > "$repo/.gitattributes"   # as in this repo
g "$repo" add .gitattributes
commit "$repo" "$T0" uninstall.sh u1
commit "$repo" "$T0" install.sh v1
release "$repo" "$T0" v0.9.0
commit "$repo" "$((T0 + 2 * DAY))" install.sh v2
commit "$repo" "$((T0 + 4 * DAY))" other.txt x
g "$repo" checkout -q -b release/v0.10.0
printf '0.10.0\n' > "$repo/VERSION"; g "$repo" add VERSION
at "$((T0 + 4 * DAY + DAY / 2))" g "$repo" commit -q -m "bump versions to 0.10.0"
release "$repo" "$((T0 + 5 * DAY))" v0.10.0
g "$repo" checkout -q main
commit "$repo" "$((T0 + 9 * DAY))" install.sh v3
release "$repo" "$((T0 + 9 * DAY))" v0.10.1-rc1

# 1. The site serves the latest release's copy: in sync, even though main and
#    a pre-release have moved on, and v0.9.0 sorts after v0.10.0 as text.
serve "$tmp/s1" install.sh v2
expect 0 "$repo" "$tmp/s1" "latest release's copy passes" "OK: install.sh"
expect 0 "$repo" "$tmp/s1" "the reference is the highest release by version" "at v0.10.0"

# 2. The 2026-12-20 incident: the site serves a copy older than the latest
#    release. The lag is dated from the release that shipped the change
#    (v0.10.0, five days ago), not from the commit (eight days ago).
serve "$tmp/s2" install.sh v1
expect 1 "$repo" "$tmp/s2" "copy older than the release fails" "STALE: install.sh"
expect 1 "$repo" "$tmp/s2" "lag is dated from the release that shipped the change" "released in v0.10.0 ("
expect 1 "$repo" "$tmp/s2" "lag is measured from the release tag date" "120h ago"

# 3. The grace period: a lag of exactly GRACE_SECS is STALE, one second less
#    is PENDING.
expect 1 "$repo" "$tmp/s2" "lag equal to the grace period fails" "STALE: install.sh" GRACE_SECS=$((5 * DAY))
expect 0 "$repo" "$tmp/s2" "lag just under the grace period passes" "PENDING: install.sh" GRACE_SECS=$((5 * DAY + 1))

# 4. The site serves main's unreleased copy, made after the release branched
#    off: passes, with a warning.
serve "$tmp/s4" install.sh v3
expect 0 "$repo" "$tmp/s4" "copy newer than the release passes as AHEAD" "AHEAD: install.sh"

# 5. The release's bytes with CRLF line endings: no shell runs that, and
#    .gitattributes must not normalise it into a match.
mkdir -p "$tmp/s5"; printf 'v2\r\n' > "$tmp/s5/install.sh"
expect 1 "$repo" "$tmp/s5" "CRLF copy of the release fails" "UNKNOWN: install.sh"

# 6. Bytes that are no version at all (hand edit, HTML error page).
serve "$tmp/s6" install.sh '<html>not the installer</html>'
expect 1 "$repo" "$tmp/s6" "copy matching no version fails" "UNKNOWN: install.sh"

# 7. The site does not serve the file.
mkdir -p "$tmp/s7"
expect 1 "$repo" "$tmp/s7" "missing copy fails" "FETCH-FAILED: install.sh"

# 8. Every file is checked; a stale one fails the run in either order, and a
#    later file that passes does not clear it.
serve "$tmp/s8" install.sh v1
serve "$tmp/s8" uninstall.sh u1
expect 1 "$repo" "$tmp/s8" "stale file after a good one fails" "OK: uninstall.sh" INSTALLER_FILES="uninstall.sh install.sh"
expect 1 "$repo" "$tmp/s8" "stale file before a good one fails" "STALE: install.sh" INSTALLER_FILES="install.sh uninstall.sh"

# 9. With no INSTALLER_FILES the guard checks all three files freenet.org
#    serves (each reported missing from an empty site, and the run fails).
out9="$(env -u INSTALLER_FILES -u REF SITE_BASE_URL="file://$tmp/s7" NOW_EPOCH="$NOW" bash "$SCRIPT" "$repo" 2>&1)"; rc9=$?
for f in install.sh install.ps1 uninstall.sh; do
  if [ "$rc9" -eq 1 ] && [[ "$out9" == *"FETCH-FAILED: $f "* ]]; then ok "default file list includes $f"
  else bad "default file list is missing $f (rc=$rc9): $out9"; fi
done

# 10. REF set to a branch with no release tag: the lag falls back to the time
#     the change landed on that branch's first-parent line. A change made on a
#     side branch nine days ago and merged an hour ago is an hour old.
repo10="$tmp/repo10"; git init -q -b main "$repo10"
commit "$repo10" "$T0" install.sh v1
g "$repo10" checkout -q -b side
commit "$repo10" "$((T0 + DAY))" install.sh v2
g "$repo10" checkout -q main
commit "$repo10" "$((T0 + 2 * DAY))" other.txt x
at "$((NOW - 3600))" g "$repo10" merge -q --no-ff -m merge side
expect 0 "$repo10" "$tmp/s2" "merged change is dated from the merge" "PENDING: install.sh" REF=main
expect 1 "$repo10" "$tmp/s2" "merged change still goes stale" "STALE: install.sh" REF=main GRACE_SECS=60

# 11. Bad settings are usage errors, not a silent pass or a verdict.
expect 2 "$repo" "$tmp/s1" "non-numeric GRACE_SECS is a usage error" "GRACE_SECS must be" GRACE_SECS=1d
expect 2 "$repo" "$tmp/s1" "an empty file list is a usage error" "names no files" INSTALLER_FILES="   "
expect 2 "$repo10" "$tmp/s1" "no release tag and no REF is a usage error" "no vX.Y.Z release tag"
# 0432001 read as octal is 144385 s, which would make the five-day lag STALE.
expect 0 "$repo" "$tmp/s2" "leading zeros are decimal, not octal" "PENDING: install.sh" GRACE_SECS=0432001

echo "$pass passed, $failn failed"
[ "$failn" -eq 0 ]
