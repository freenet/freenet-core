#!/usr/bin/env bash
# Check that the gateway list on freenet.org is signed with the key this tree
# trusts (#6565). Run by release.yml before a release: nodes ignore a list they
# cannot verify and say so only in their log, so a list that was edited and not
# signed again would otherwise go unnoticed.
#
# A list that is there but not validly signed fails. A website that does not
# answer only warns: nodes then use the gateways they know, and an outage must
# not hold up an urgent release.
#
# Usage: scripts/check-gateway-list.sh
# Env:
#   SKIP_GATEWAY_LIST_CHECK=true  do not check. release.yml takes it from the
#     repository variable of that name, so that someone who controls the website
#     cannot hold up an urgent release.
#   GATEWAY_LIST_VERIFIER  for tests: a command to run instead of building
#     freenet-release-sign.
set -euo pipefail

if [ "${SKIP_GATEWAY_LIST_CHECK:-}" = true ]; then
  echo "::warning title=Gateway list not checked::SKIP_GATEWAY_LIST_CHECK is set. Remove that repository variable once the list on freenet.org is validly signed."
  exit 0
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
URL=https://freenet.org/keys/gateways.toml
KEYSET="$ROOT/crates/core/src/config/gateway-list/keyset.bin"
HELP="See 'Signing the gateway list' in docs/RELEASING.md."

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

for name in gateways.toml gateways.toml.sigset; do
  status="$(curl -sSL --retry 3 --max-time 30 -o "$work/$name" -w '%{http_code}' \
    "${URL%gateways.toml}$name")" || status=000
  case "$status" in
    200) ;;
    404 | 410)
      echo "::error title=Gateway list is not signed::${URL%gateways.toml}$name gave HTTP $status, so nodes would ignore the gateway list. $HELP"
      exit 1
      ;;
    *)
      echo "::warning title=Gateway list not checked::Could not download $name from freenet.org (HTTP $status)."
      exit 0
      ;;
  esac
done

if [ -n "${GATEWAY_LIST_VERIFIER:-}" ]; then
  verifier=("$GATEWAY_LIST_VERIFIER")
else
  verifier=(cargo run --quiet --locked --manifest-path "$ROOT/Cargo.toml" -p freenet-release-sign --)
fi
if ! "${verifier[@]}" verify --kind gateway-list --keyset "$KEYSET" \
  --manifest "$work/gateways.toml" --sigset "$work/gateways.toml.sigset"; then
  echo "::error title=Gateway list signature is bad::Nodes would ignore the gateway list on freenet.org. If it changed in the last 10 minutes, the website may be serving one new file and one old one: wait and run this again. Otherwise sign it again. $HELP"
  exit 1
fi
