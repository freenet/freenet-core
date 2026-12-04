#!/usr/bin/env bash
# Tests scripts/check-release-keys.sh (#6564): it must fail on the placeholders,
# on the marker alone, on a placeholder digest alone (either role), on a
# missing key set and on identical key sets, and pass only on two distinct
# non-placeholder key sets with no marker.
#
# The placeholder bytes come from scripts/testdata/release-keys/, NOT from the
# committed key sets, so every case keeps running after the key ceremony
# replaces the committed placeholders. release_keys.rs
# `placeholder_digests_in_the_release_check_match_the_seeds` pins the testdata
# to the seeds.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
SCRIPT="$HERE/check-release-keys.sh"
TD="$HERE/testdata/release-keys"
REL=crates/core/src/bin/commands/update/release-keys
pass=0; failn=0
ok()  { echo "ok - $1"; pass=$((pass + 1)); }
bad() { echo "not ok - $1"; failn=$((failn + 1)); }

tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
tree() { # $1 = dir, $2 = release key set file, $3 = recovery key set file
  mkdir -p "$1/$REL"
  cp "$2" "$1/$REL/release-keyset.bin"
  cp "$3" "$1/$REL/recovery-keyset.bin"
}
expect() { # $1 = want rc (0|1), $2 = dir, $3 = name, $4 = expected output fragment
  local out rc=0
  out="$(bash "$SCRIPT" "$2" 2>&1)" || rc=$?
  if [ "$rc" -eq "$1" ] && [[ "$out" == *"$4"* ]]; then ok "$3"; else bad "$3 (rc=$rc): $out"; fi
}
head -c 2636 /dev/urandom > "$tmp/real-release.bin"
head -c 2636 /dev/urandom > "$tmp/real-recovery.bin"

# 0. The testdata really is the placeholders the script names.
for role in release recovery; do
  var="PLACEHOLDER_$(echo "$role" | tr a-z A-Z)_SHA256"
  want="$(grep -E "^$var=" "$SCRIPT" | cut -d= -f2)"
  got="$(sha256sum "$TD/placeholder-$role-keyset.bin" | cut -d' ' -f1)"
  if [ -n "$want" ] && [ "$want" = "$got" ]; then ok "testdata $role placeholder matches $var"; else bad "testdata $role placeholder ($got) != $var ($want)"; fi
done

# 1. The tree as committed: refused while the marker exists, passes after.
if [ -e "$ROOT/$REL/PLACEHOLDER-KEYS-DO-NOT-RELEASE" ]; then
  expect 1 "$ROOT" "committed placeholders are refused" "PLACEHOLDER-KEYS-DO-NOT-RELEASE exists"
else
  expect 0 "$ROOT" "committed real key sets pass" "OK:"
fi

# 2. Both placeholders, marker deleted: still refused.
d="$tmp/no-marker"; tree "$d" "$TD/placeholder-release-keyset.bin" "$TD/placeholder-recovery-keyset.bin"
expect 1 "$d" "placeholder digests without the marker are refused" "PUBLIC placeholder key set"

# 3. Distinct non-placeholder key sets, no marker: passes.
d="$tmp/real"; tree "$d" "$tmp/real-release.bin" "$tmp/real-recovery.bin"
expect 0 "$d" "distinct non-placeholder key sets pass" "OK:"

# 4. Marker present with real-looking key sets: refused by the marker alone.
touch "$d/$REL/PLACEHOLDER-KEYS-DO-NOT-RELEASE"
expect 1 "$d" "marker alone is refused" "PLACEHOLDER-KEYS-DO-NOT-RELEASE exists"
rm "$d/$REL/PLACEHOLDER-KEYS-DO-NOT-RELEASE"

# 5. Half done: one real key set, the other still a placeholder (either way).
d="$tmp/half-recovery"; tree "$d" "$tmp/real-release.bin" "$TD/placeholder-recovery-keyset.bin"
expect 1 "$d" "a placeholder recovery set alone is refused" "recovery-keyset.bin is a PUBLIC placeholder"
d="$tmp/half-release"; tree "$d" "$TD/placeholder-release-keyset.bin" "$tmp/real-recovery.bin"
expect 1 "$d" "a placeholder release set alone is refused" "release-keyset.bin is a PUBLIC placeholder"

# 6. Missing key set.
d="$tmp/missing"; mkdir -p "$d/$REL"; cp "$tmp/real-release.bin" "$d/$REL/release-keyset.bin"
expect 1 "$d" "missing recovery key set is refused" "recovery-keyset.bin is missing"

# 7. Identical key sets.
d="$tmp/same"; tree "$d" "$tmp/real-release.bin" "$tmp/real-release.bin"
expect 1 "$d" "identical release and recovery key sets are refused" "identical"

echo "$pass passed, $failn failed"
[ "$failn" -eq 0 ]
