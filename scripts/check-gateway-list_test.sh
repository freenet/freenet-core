#!/usr/bin/env bash
# Tests scripts/check-gateway-list.sh (#6565) with a stub curl and verifier.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir "$work/bin"
# Writes the body to -o and prints the status set for that file.
cat > "$work/bin/curl" <<'STUB'
#!/usr/bin/env bash
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift 2 ;;
    *) url="$1"; shift ;;
  esac
done
case "$url" in
  https://freenet.org/keys/gateways.toml) status="$LIST_STATUS" ;;
  https://freenet.org/keys/gateways.toml.sigset) status="$SIGSET_STATUS" ;;
  *) echo "unexpected URL $url" >&2; exit 9 ;;
esac
printf 'body of %s' "$url" > "$out"
printf '%s' "$status"
[ "$status" != 000 ]
STUB
# Accepts only the two downloaded files, each in its own place.
cat > "$work/bin/verifier" <<'STUB'
#!/usr/bin/env bash
[ "$1 $2 $3 $4" = "verify --kind gateway-list --keyset" ] && [ -s "$5" ] || exit 8
[ "$(cat "$7")" = "body of https://freenet.org/keys/gateways.toml" ] || exit 8
[ "$(cat "$9")" = "body of https://freenet.org/keys/gateways.toml.sigset" ] || exit 8
exit "$VERIFY_EXIT"
STUB
chmod +x "$work/bin/curl" "$work/bin/verifier"

fails=0
# check <want exit> <want output> <list status> <sigset status> <verifier exit> <name>
check() {
  local got=0 out
  out="$(PATH="$work/bin:$PATH" LIST_STATUS=$3 SIGSET_STATUS=$4 VERIFY_EXIT=$5 \
    GATEWAY_LIST_VERIFIER="$work/bin/verifier" bash "$HERE/check-gateway-list.sh" 2>&1)" || got=$?
  if [ "$got" = "$1" ] && [[ "$out" == *"$2"* ]]; then
    echo "ok   - $6"
  else
    echo "FAIL - $6: exit $got, output: $out"
    fails=$((fails + 1))
  fi
}

check 0 "" 200 200 0 "a validly signed list passes"
check 1 "signature is bad" 200 200 1 "a bad signature fails"
check 1 "is not signed" 200 404 0 "a missing signature fails"
check 1 "is not signed" 404 200 0 "a missing list fails"
check 0 "::warning" 000 200 1 "an unreachable website only warns"
check 0 "::warning" 200 503 1 "a website error only warns"
check 0 "::warning" 429 200 1 "being rate-limited only warns"
SKIP_GATEWAY_LIST_CHECK=true check 0 "SKIP_GATEWAY_LIST_CHECK is set" 200 404 1 "the override skips the check"
SKIP_GATEWAY_LIST_CHECK='' check 1 "is not signed" 200 404 0 "an unset override does not"

if grep -qE '^ +run: bash scripts/check-gateway-list\.sh$' "$HERE/../.github/workflows/release.yml"; then
  echo "ok   - release.yml runs the check"
else
  echo "FAIL - release.yml does not run the check"
  fails=$((fails + 1))
fi

[ "$fails" -eq 0 ] || { echo "$fails failed"; exit 1; }
