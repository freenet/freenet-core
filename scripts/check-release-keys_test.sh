#!/usr/bin/env bash
# Tests scripts/check-release-keys.sh (#6564): it must fail on the committed
# placeholders, on the marker alone, on a placeholder digest alone, on a missing
# key set and on identical key sets, and pass only on two distinct non-placeholder
# key sets with no marker.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
SCRIPT="$HERE/check-release-keys.sh"
REL=crates/core/src/bin/commands/update/release-keys
pass=0; failn=0
ok()  { echo "ok - $1"; pass=$((pass + 1)); }
bad() { echo "not ok - $1"; failn=$((failn + 1)); }

tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
mk() { # $1 = dir; copies the committed key dir
  mkdir -p "$1/$REL"
  cp "$ROOT/$REL/release-keyset.bin" "$ROOT/$REL/recovery-keyset.bin" "$1/$REL/"
}
expect() { # $1 = want rc (0|1), $2 = dir, $3 = name, $4 = expected stderr/stdout fragment
  local out rc=0
  out="$(bash "$SCRIPT" "$2" 2>&1)" || rc=$?
  if [ "$rc" -eq "$1" ] && [[ "$out" == *"$4"* ]]; then ok "$3"; else bad "$3 (rc=$rc): $out"; fi
}

# 1. The tree as committed. While the placeholders are in place this must fail;
#    once the real keys land it must pass. Either way the outcome must agree
#    with the marker's presence.
if [ -e "$ROOT/$REL/PLACEHOLDER-KEYS-DO-NOT-RELEASE" ]; then
  expect 1 "$ROOT" "committed placeholders are refused" "PLACEHOLDER-KEYS-DO-NOT-RELEASE exists"
else
  expect 0 "$ROOT" "committed real key sets pass" "OK:"
fi

# 2. Marker deleted but placeholder key sets still committed: still refused.
d="$tmp/no-marker"; mk "$d"
expect 1 "$d" "placeholder digest without the marker is refused" "PUBLIC placeholder key set"

# 3. Distinct non-placeholder key sets, no marker: passes.
d="$tmp/real"; mkdir -p "$d/$REL"
head -c 2636 /dev/urandom > "$d/$REL/release-keyset.bin"
head -c 2636 /dev/urandom > "$d/$REL/recovery-keyset.bin"
expect 0 "$d" "distinct non-placeholder key sets pass" "OK:"

# 4. Marker present with real-looking key sets: refused by the marker alone.
touch "$d/$REL/PLACEHOLDER-KEYS-DO-NOT-RELEASE"
expect 1 "$d" "marker alone is refused" "PLACEHOLDER-KEYS-DO-NOT-RELEASE exists"
rm "$d/$REL/PLACEHOLDER-KEYS-DO-NOT-RELEASE"

# 5. One placeholder key set left in (recovery ceremony not done yet).
d5="$tmp/half"; mkdir -p "$d5/$REL"
cp "$d/$REL/release-keyset.bin" "$d5/$REL/"
cp "$ROOT/$REL/recovery-keyset.bin" "$d5/$REL/"
# Needs the placeholder bytes, which exist in the tree only until the real
# key sets are committed.
if [ ! -e "$ROOT/$REL/PLACEHOLDER-KEYS-DO-NOT-RELEASE" ]; then
  ok "half-placeholder case skipped: real key sets are committed"
else
  expect 1 "$d5" "a placeholder recovery set alone is refused" "recovery-keyset.bin is a PUBLIC placeholder"
fi

# 6. Missing key set.
d="$tmp/missing"; mkdir -p "$d/$REL"
head -c 2636 /dev/urandom > "$d/$REL/release-keyset.bin"
expect 1 "$d" "missing recovery key set is refused" "recovery-keyset.bin is missing"

# 7. Identical key sets.
d="$tmp/same"; mkdir -p "$d/$REL"
head -c 2636 /dev/urandom > "$d/$REL/release-keyset.bin"
cp "$d/$REL/release-keyset.bin" "$d/$REL/recovery-keyset.bin"
expect 1 "$d" "identical release and recovery key sets are refused" "identical"

echo "$pass passed, $failn failed"
[ "$failn" -eq 0 ]
