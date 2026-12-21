#!/usr/bin/env bash
# Tests scripts/check-website-installers.sh: the daily guard that the copies of
# the installers served from freenet.org (mirrored by hand into freenet/web)
# have not fallen behind scripts/ on freenet-core main.
#
# WHY: on 2026-12-20 https://freenet.org/install.sh was still the 2026-12-15
# version, so the merged non-systemd fixes (#6850, #6865) never reached anyone
# running `curl https://freenet.org/install.sh | sh`, and nothing noticed.
#
# Each case builds a throwaway git repo whose commits have fixed committer
# dates, serves a "live" directory over file://, and pins NOW_EPOCH, so the
# result depends only on the fixture.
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

# commit <repo> <epoch> <file> <content>
commit() {
  mkdir -p "$1/scripts"
  printf '%s\n' "$4" > "$1/scripts/$3"
  git -C "$1" add "scripts/$3"
  GIT_AUTHOR_DATE="@$2 +0000" GIT_COMMITTER_DATE="@$2 +0000" \
    git -C "$1" -c user.name=t -c user.email=t@t commit -q -m "$3 at $2"
}
# serve <dir> <file> <content>: what freenet.org would return
serve() { mkdir -p "$1"; printf '%s\n' "$3" > "$1/$2"; }
# expect <want rc> <repo> <site dir> <name> <fragment> [extra env...]
expect() {
  local want=$1 repo=$2 site=$3 name=$4 frag=$5; shift 5
  local out rc=0
  out="$(env SITE_BASE_URL="file://$site" INSTALLER_FILES="install.sh" NOW_EPOCH="$NOW" "$@" \
    bash "$SCRIPT" "$repo" 2>&1)" || rc=$?
  if [ "$rc" -eq "$want" ] && [[ "$out" == *"$frag"* ]]; then ok "$name"
  else bad "$name (rc=$rc, want $want, want output containing '$frag'): $out"; fi
}

repo="$tmp/repo"; git init -q "$repo"
commit "$repo" "$T0" install.sh v1
commit "$repo" "$((T0 + 2 * DAY))" install.sh v2
commit "$repo" "$((T0 + 3 * DAY))" install.sh v3

# 1. The site serves main's current copy.
serve "$tmp/s1" install.sh v3
expect 0 "$repo" "$tmp/s1" "live copy equal to main passes" "OK: install.sh"

# 2. The 2026-12-20 incident: the site still serves an older version and main
#    moved on days ago. Drift is dated from the FIRST commit after the served
#    version (v2, eight days before NOW), not from the newest one.
serve "$tmp/s2" install.sh v1
expect 1 "$repo" "$tmp/s2" "live copy days behind main fails" "STALE: install.sh"
expect 1 "$repo" "$tmp/s2" "staleness is dated from the first unsynced commit" "192h"

# 3. Main changed less than a day ago: the sync PR is allowed time to land.
repo3="$tmp/repo3"; git init -q "$repo3"
commit "$repo3" "$T0" install.sh v1
commit "$repo3" "$((NOW - 3600))" install.sh v2
expect 0 "$repo3" "$tmp/s2" "live copy behind by under a day passes" "PENDING: install.sh"

# 4. The grace period is configurable, and is a strict bound.
expect 1 "$repo3" "$tmp/s2" "GRACE_SECS shorter than the lag fails" "STALE: install.sh" GRACE_SECS=60

# 5. The site serves bytes that are no version of main's file (hand edit, a
#    truncated deploy, an HTML error page): fail at once, no grace.
serve "$tmp/s5" install.sh '<html>not the installer</html>'
expect 1 "$repo" "$tmp/s5" "live copy matching no version fails" "UNKNOWN: install.sh"

# 6. The site does not serve the file at all.
mkdir -p "$tmp/s6"
expect 1 "$repo" "$tmp/s6" "missing live copy fails" "FETCH-FAILED: install.sh"

# 7. Every file is checked, and one stale file fails the run even when the
#    others are fine; the report names each.
commit "$repo" "$T0" uninstall.sh u1
serve "$tmp/s7" install.sh v1
serve "$tmp/s7" uninstall.sh u1
expect 1 "$repo" "$tmp/s7" "one stale file among several fails" "OK: uninstall.sh" \
  INSTALLER_FILES="uninstall.sh install.sh"
expect 1 "$repo" "$tmp/s7" "the stale file is named among several" "STALE: install.sh" \
  INSTALLER_FILES="uninstall.sh install.sh"
# A later file that passes must not clear an earlier failure.
expect 1 "$repo" "$tmp/s7" "a stale file before a good one still fails" "STALE: install.sh" \
  INSTALLER_FILES="install.sh uninstall.sh"

# 8. With no INSTALLER_FILES the guard checks all three files freenet.org
#    serves (each is reported as missing from an empty site).
mkdir -p "$tmp/s8"
out8="$(env -u INSTALLER_FILES SITE_BASE_URL="file://$tmp/s8" NOW_EPOCH="$NOW" bash "$SCRIPT" "$repo" 2>&1)"
for f in install.sh install.ps1 uninstall.sh; do
  if [[ "$out8" == *"FETCH-FAILED: $f "* ]]; then ok "default file list includes $f"
  else bad "default file list is missing $f: $out8"; fi
done

# 9. A malformed setting is a usage error, not a silent pass or a stale verdict.
expect 2 "$repo" "$tmp/s1" "non-numeric GRACE_SECS is a usage error" "GRACE_SECS must be" GRACE_SECS=1d

echo "$pass passed, $failn failed"
[ "$failn" -eq 0 ]
