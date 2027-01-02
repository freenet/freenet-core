#!/usr/bin/env bash
#
# Old-updater rehearsal: drive a RELEASED freenet binary's own auto-updater,
# installed and supervised the way users run it, to a target release served
# from a local mock of GitHub. Used only by
# .github/workflows/old-updater-rehearsal.yml; see that file's header for why.
#
# Subcommands (all run on the runner, in this order):
#   install-old    install the old release with the user-facing installer,
#                  binary only (no service yet, so nothing can reach the real
#                  GitHub before the redirect is in place)
#   run            certificates, OS trust, mock, hosts redirect, service
#                  start, then wait for the target version to install, run and
#                  commit its post-update probation; exits non-zero on failure
#   teardown       stop the service, stop the mock, restore the hosts file and
#                  remove the throwaway CA (idempotent, safe after a failure)
#   collect        copy logs and state into $REHEARSAL_OUT for upload
#
# Inputs (environment): OLD_VERSION (e.g. 0.2.172), TARGET_TAG (e.g. v0.2.178),
# REHEARSAL_DIR (work dir holding assets/ and asset-names.txt), REHEARSAL_OUT.
#
# This script never talks to the GitHub API, and the workflow never gives it a
# token: the target release's files are fetched by an earlier workflow step.
#
# The commit check reads the target's own log lines. Their wording is owned by
# crates/core/src/bin/commands/rollback.rs (`commit_announcement` and the
# "Auto-update probation passed" info!), and the marker file and pin names
# (update_probation.json, known_bad_version) by the same file. A reword there
# turns this rehearsal red, not falsely green.

set -uo pipefail

REPO="freenet/freenet-core"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
: "${REHEARSAL_DIR:?}"
: "${REHEARSAL_OUT:=$REHEARSAL_DIR/out}"
MOCK_HOSTS=(github.com api.github.com objects.githubusercontent.com release-assets.githubusercontent.com)
# Released nodes up to 0.2.177 report central telemetry by default, and the
# service does not inherit our environment. Pointing the collector's host at
# loopback keeps rehearsal nodes out of production telemetry on every OS
# without depending on per-OS config paths. 0.2.172-0.2.177 use port 4318,
# where nothing listens; later releases use https on 443, which IS the mock,
# and their handshake fails only because the leaf has no SAN for that name and
# the CA's name constraints forbid one. Keep both properties.
BLACKHOLE_HOSTS=(telemetry.freenet.org)
HOSTS_MARK="# old-updater-rehearsal"
CA_CN="Freenet old-updater rehearsal throwaway CA"
# Wall-clock budget for detect -> stage -> exit 42 -> install -> restart ->
# 60 s healthy window. The detection check alone has 0-60 s of jitter.
WAIT_SECS="${REHEARSAL_WAIT_SECS:-900}"

log()  { printf '[rehearsal] %s\n' "$*"; }

# Run a command for at most $1 seconds. Teardown must finish even when a
# command waits on something that never comes (an authorization prompt, a
# service manager), and macOS has no `timeout`.
bounded() {
  local secs="$1"; shift
  "$@" &
  local pid=$! i
  for ((i = 0; i < secs * 5; i++)); do
    kill -0 "$pid" 2>/dev/null || { wait "$pid"; return $?; }
    sleep 0.2
  done
  printf '[rehearsal] gave up after %ss: %s\n' "$secs" "$*" >&2
  kill "$pid" 2>/dev/null
  return 124
}
fail() {
  printf '::error::%s\n' "$*" >&2
  # What the resolver saw, for a failure that turns out to be name resolution.
  if [ "${OS:-}" = macos ] && [ -n "${REHEARSAL_DIR:-}" ]; then
    { echo "== /etc/hosts"; cat /etc/hosts
      echo "== dscacheutil github.com"; dscacheutil -q host -a name github.com
      echo "== dscacheutil api.github.com"; dscacheutil -q host -a name api.github.com
      echo "== scutil --dns"; scutil --dns
      echo "== env proxies"; env | grep -i _proxy
    } > "$REHEARSAL_DIR/resolver-on-failure.txt" 2>&1
    sed -n '1,60p' "$REHEARSAL_DIR/resolver-on-failure.txt" >&2
  fi
  exit 1
}

case "$(uname -s)" in
  Linux)  OS=linux ;;
  Darwin) OS=macos ;;
  MINGW*|MSYS*|CYGWIN*) OS=windows ;;
  *) fail "unsupported OS $(uname -s)" ;;
esac

if [ "$OS" = windows ]; then
  # Paths stay in Git Bash form (/d/a/...); MSYS converts them for native
  # programs (python, openssl, curl). No argument here is a bare /option.
  HOSTS_FILE="/c/Windows/System32/drivers/etc/hosts"
  LOCALAPPDATA_U="$(cygpath -u "$LOCALAPPDATA")"
  BIN="$LOCALAPPDATA_U/Freenet/bin/freenet.exe"
  HOME_U="$(cygpath -u "$USERPROFILE")"
  STATE_DIR="$HOME_U/.local/state/freenet"
  LOG_DIRS=("$LOCALAPPDATA_U/freenet/logs" "$STATE_DIR")
  SUDO=""
  PY=python
else
  HOSTS_FILE="/etc/hosts"
  BIN="$HOME/.local/bin/freenet"
  STATE_DIR="$HOME/.local/state/freenet"
  if [ "$OS" = macos ]; then
    LOG_DIRS=("$HOME/Library/Logs/freenet" "$STATE_DIR")
  else
    LOG_DIRS=("$STATE_DIR")
  fi
  SUDO=sudo
  PY=python3
fi

triple() {
  case "$OS/$(uname -m)" in
    linux/x86_64) echo x86_64-unknown-linux-musl ;;
    linux/aarch64) echo aarch64-unknown-linux-musl ;;
    macos/arm64) echo aarch64-apple-darwin ;;
    macos/x86_64) echo x86_64-apple-darwin ;;
    windows/*) echo x86_64-pc-windows-msvc ;;
    *) fail "no release asset for $OS/$(uname -m)" ;;
  esac
}

archive_name() {
  local t; t="$(triple)"
  if [ "$OS" = windows ]; then echo "freenet-$t.zip"; else echo "freenet-$t.tar.gz"; fi
}

# The asset names the platform needs, for the download step.
cmd_asset_patterns() {
  local t; t="$(triple)"
  printf '%s\n' SHA256SUMS.txt SHA256SUMS.txt.sig SHA256SUMS.txt.sigset SHA256SUMS.txt.sshsig \
    "$(archive_name)" "fdev-$t.$( [ "$OS" = windows ] && echo zip || echo tar.gz)"
}

cmd_install_old() {
  : "${OLD_VERSION:?}"
  log "installing freenet $OLD_VERSION with the user-facing installer (binary only)"
  if [ "$OS" = windows ]; then
    FREENET_VERSION="$OLD_VERSION" FREENET_NO_SERVICE=1 \
      powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$(cygpath -w "$REPO_ROOT/scripts/install.ps1")" \
      || fail "install.ps1 failed for $OLD_VERSION"
  else
    FREENET_VERSION="$OLD_VERSION" FREENET_NO_SERVICE=1 sh "$REPO_ROOT/scripts/install.sh" \
      || fail "install.sh failed for $OLD_VERSION"
  fi
  [ -x "$BIN" ] || [ -f "$BIN" ] || fail "installer left no binary at $BIN"
  local got; got="$("$BIN" --version 2>&1 | sed -n 's/^Freenet version: \([^ ]*\).*/\1/p' | head -n 1)"
  [ "$got" = "$OLD_VERSION" ] || fail "installed binary reports '$got', expected $OLD_VERSION"
  log "installed $BIN at $got"
}

make_certs() {
  local d="$REHEARSAL_DIR/tls"
  rm -rf "$d"; mkdir -p "$d"
  cat > "$d/ca.cnf" <<EOF
[req]
distinguished_name = dn
x509_extensions = v3_ca
prompt = no
[dn]
CN = $CA_CN
[v3_ca]
basicConstraints = critical,CA:TRUE,pathlen:0
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash
nameConstraints = critical,permitted;DNS:github.com,permitted;DNS:githubusercontent.com
EOF
  local san="" i=1
  for h in "${MOCK_HOSTS[@]}"; do san="${san}DNS.$i = $h"$'\n'; i=$((i + 1)); done
  cat > "$d/leaf.cnf" <<EOF
[req]
distinguished_name = dn
prompt = no
[dn]
CN = github.com
[v3_leaf]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = @alt
authorityKeyIdentifier = keyid
[alt]
$san
EOF
  openssl req -x509 -new -newkey rsa:2048 -nodes -sha256 -days 2 \
    -keyout "$d/ca.key" -out "$d/ca.crt" -config "$d/ca.cnf" >/dev/null 2>&1 || fail "CA generation failed"
  openssl req -new -newkey rsa:2048 -nodes -sha256 \
    -keyout "$d/leaf.key" -out "$d/leaf.csr" -config "$d/leaf.cnf" >/dev/null 2>&1 || fail "leaf CSR failed"
  openssl x509 -req -in "$d/leaf.csr" -CA "$d/ca.crt" -CAkey "$d/ca.key" -CAcreateserial \
    -sha256 -days 2 -extfile "$d/leaf.cnf" -extensions v3_leaf -out "$d/leaf.crt" >/dev/null 2>&1 \
    || fail "leaf signing failed"
  # The CA key is never needed again: deleting it means the trusted CA can sign
  # nothing else for the rest of the job.
  rm -f "$d/ca.key" "$d/ca.srl" "$d/leaf.csr"
  openssl x509 -in "$d/leaf.crt" -noout -subject -ext subjectAltName 2>/dev/null || true
}

trust_ca() {
  local ca="$REHEARSAL_DIR/tls/ca.crt"
  case "$OS" in
    linux)
      $SUDO cp "$ca" /usr/local/share/ca-certificates/old-updater-rehearsal.crt
      $SUDO update-ca-certificates >/dev/null || fail "update-ca-certificates failed" ;;
    macos)
      $SUDO security add-trusted-cert -d -r trustRoot -k /Library/Keychains/System.keychain "$ca" \
        || fail "security add-trusted-cert failed" ;;
    windows)
      certutil.exe -f -addstore Root "$(cygpath -w "$ca")" >/dev/null || fail "certutil -addstore failed" ;;
  esac
  log "throwaway CA trusted in the OS store"
}

untrust_ca() {
  case "$OS" in
    linux)
      if [ -f /usr/local/share/ca-certificates/old-updater-rehearsal.crt ]; then
        $SUDO rm -f /usr/local/share/ca-certificates/old-updater-rehearsal.crt
        $SUDO update-ca-certificates --fresh >/dev/null 2>&1 || true
      fi ;;
    macos)
      # Deleting the certificate removes the trust anchor; its admin trust
      # setting has nothing left to apply to. Anything that edits trust
      # settings (`remove-trusted-cert -d`, `delete-certificate -t`) waits for
      # an authorization prompt on a headless runner, so neither is used.
      bounded 30 $SUDO security delete-certificate -c "$CA_CN" /Library/Keychains/System.keychain || true
      if security find-certificate -c "$CA_CN" /Library/Keychains/System.keychain >/dev/null 2>&1; then
        printf '::warning::throwaway CA is still in the System keychain\n' >&2
      else
        log "throwaway CA removed from the System keychain"
      fi ;;
    windows)
      bounded 30 certutil.exe -delstore Root "$CA_CN" >/dev/null 2>&1 || true
      local rc=0
      bounded 30 certutil.exe -store Root "$CA_CN" >/dev/null 2>&1 || rc=$?
      case "$rc" in
        0) printf '::warning::throwaway CA is still in the Root store\n' >&2 ;;
        124) printf '::warning::could not verify the throwaway CA was removed (certutil timed out)\n' >&2 ;;
        *) log "throwaway CA removed from the Root store (certutil -store rc=$rc)" ;;
      esac ;;
  esac
}

# Replace the hosts file with $1. On macOS by rename, so mDNSResponder never
# reads a half-written file; elsewhere in place (a rename can fail on a
# bind-mounted /etc/hosts, and Windows has no atomic replace from Git Bash).
write_hosts() {
  if [ "$OS" = macos ]; then
    $SUDO cp "$1" /etc/hosts.rehearsal-new && $SUDO mv -f /etc/hosts.rehearsal-new "$HOSTS_FILE" \
      || { $SUDO rm -f /etc/hosts.rehearsal-new; return 1; }
  else
    $SUDO cp "$1" "$HOSTS_FILE"
  fi
}

# True when a hosts-file line maps one of the redirected or blackholed names.
names_ours() {
  awk -v names=" ${MOCK_HOSTS[*]} ${BLACKHOLE_HOSTS[*]} " '
    /^[[:space:]]*#/ { next }
    { l = $0; sub(/\r$/, "", l); n = split(l, f)
      for (i = 2; i <= n; i++) { if (f[i] ~ /^#/) break; if (index(names, " " f[i] " ")) { print; next } } }'
}

redirect_hosts() {
  local with_v6="$1" tmp="$REHEARSAL_DIR/hosts.new" pre
  cp "$HOSTS_FILE" "$REHEARSAL_DIR/hosts.orig"
  # An existing entry for one of these names (some runner images pin
  # github.com) would compete with ours: on macOS both are returned and the
  # node may reach the real GitHub. Our lines go first and existing entries
  # for these names are commented out; teardown restores the original file.
  pre="$(names_ours < "$HOSTS_FILE")"
  [ -z "$pre" ] || log "existing hosts entries for redirected names (disabled for the rehearsal): $pre"
  # No inline comment on an address line: macOS parses a trailing
  # "# text" as an alias and then ignores the IPv4 entry, so github.com
  # resolved to ::1 (the mock) and to the real GitHub over IPv4, and Happy
  # Eyeballs picked either. The block is delimited by comment lines instead.
  { printf '%s BEGIN\n' "$HOSTS_MARK"
    for h in "${MOCK_HOSTS[@]}"; do
      printf '127.0.0.1 %s\n' "$h"
      [ "$with_v6" = 1 ] && printf '::1 %s\n' "$h"
    done
    for h in "${BLACKHOLE_HOSTS[@]}"; do
      printf '127.0.0.1 %s\n::1 %s\n' "$h" "$h"
    done
    printf '%s END\n' "$HOSTS_MARK"
    awk -v names=" ${MOCK_HOSTS[*]} ${BLACKHOLE_HOSTS[*]} " -v mark="$HOSTS_MARK" '
      /^[[:space:]]*#/ { print; next }
      { hit = 0; l = $0; sub(/\r$/, "", l); n = split(l, f)
        for (i = 2; i <= n; i++) { if (f[i] ~ /^#/) break; if (index(names, " " f[i] " ")) hit = 1 }
        if (hit) print "#" $0 " " mark; else print }' "$HOSTS_FILE"
  } > "$tmp"
  write_hosts "$tmp" || fail "could not write $HOSTS_FILE"
  flush_dns
  log "hosts redirect in place for ${MOCK_HOSTS[*]} (IPv6: $with_v6); blackholed: ${BLACKHOLE_HOSTS[*]}"
  if [ "$OS" = macos ]; then macos_settle_resolver "$tmp"; fi
}

# Every redirected name must resolve to loopback only, in both families: a
# real address in either lets a connection race reach the real GitHub. On
# macOS mDNSResponder sometimes serves the real IPv4 address while the hosts
# file names 127.0.0.1 (seen in about one job in four, persisting through
# cache flushes). The file is replaced in place by `cp`, so a reload can read
# it mid-write. Writes are now a rename (write_hosts); the rewrite-and-check
# loop stays, and every attempt is logged, so a different cause would show.
macos_resolver_view_ok() {
  local h view bad
  for h in "${MOCK_HOSTS[@]}" "${BLACKHOLE_HOSTS[@]}"; do
    view="$(dscacheutil -q host -a name "$h" 2>&1)"
    bad="$(printf '%s\n' "$view" | awk '/^ip(v6)?_address:/ && $2 != "127.0.0.1" && $2 != "::1"')"
    if [ -n "$bad" ] || [[ "$view" != *"ip_address: 127.0.0.1"* ]]; then
      RESOLVER_VIEW="$h: $(printf '%s' "$view" | tr '\n' ' ')"
      return 1
    fi
  done
  return 0
}

macos_settle_resolver() {
  local tmp="$1" attempt i
  RESOLVER_VIEW=""
  for attempt in 1 2 3 4; do
    for i in $(seq 1 10); do
      if macos_resolver_view_ok; then
        log "resolver maps every redirected name to loopback only (write $attempt)"
        return 0
      fi
      flush_dns; sleep 1
    done
    log "resolver still not loopback-only after write $attempt: $RESOLVER_VIEW; rewriting the hosts file"
    write_hosts "$tmp" || fail "could not write $HOSTS_FILE"
    sleep 2
    flush_dns
  done
  fail "resolver does not map the redirected names to loopback only: $RESOLVER_VIEW"
}

restore_hosts() {
  [ -f "$HOSTS_FILE" ] || return 0
  if [ -f "$REHEARSAL_DIR/hosts.orig" ]; then
    write_hosts "$REHEARSAL_DIR/hosts.orig" && rm -f "$REHEARSAL_DIR/hosts.orig"
  fi
  if grep -qF "$HOSTS_MARK" "$HOSTS_FILE"; then
    local tmp="$REHEARSAL_DIR/hosts.clean"
    awk -v mark="$HOSTS_MARK" '
      $0 == mark " BEGIN" { skip = 1; next }
      $0 == mark " END" { skip = 0; next }
      skip { next }
      index($0, " " mark) && substr($0, 1, 1) == "#" {
        line = substr($0, 2); sub(" " mark "$", "", line); print line; next }
      { print }' "$HOSTS_FILE" > "$tmp"
    write_hosts "$tmp"
  fi
  flush_dns
  log "hosts file restored"
}

flush_dns() {
  case "$OS" in
    macos) $SUDO dscacheutil -flushcache 2>/dev/null; $SUDO killall -HUP mDNSResponder 2>/dev/null || true ;;
    windows) ipconfig.exe //flushdns >/dev/null 2>&1 || ipconfig.exe /flushdns >/dev/null 2>&1 || true ;;
    linux) $SUDO resolvectl flush-caches 2>/dev/null || true ;;
  esac
}

start_mock() {
  local ready="$REHEARSAL_DIR/mock.ready"
  rm -f "$ready" "$REHEARSAL_DIR/requests.jsonl"
  : > "$REHEARSAL_DIR/requests.jsonl"
  $SUDO "$PY" "$SCRIPT_DIR/mock_github.py" \
    --tag "$TARGET_TAG" --assets-dir "$REHEARSAL_DIR/assets" \
    --asset-names "$REHEARSAL_DIR/asset-names.txt" \
    --cert "$REHEARSAL_DIR/tls/leaf.crt" --key "$REHEARSAL_DIR/tls/leaf.key" \
    --request-log "$REHEARSAL_DIR/requests.jsonl" --ready-file "$ready" \
    > "$REHEARSAL_DIR/mock.out" 2>&1 &
  echo $! > "$REHEARSAL_DIR/mock.pid"
  local i
  for i in $(seq 1 50); do [ -s "$ready" ] && break; sleep 0.2; done
  [ -s "$ready" ] || { cat "$REHEARSAL_DIR/mock.out" >&2; fail "mock server did not start"; }
  log "mock: $(cat "$ready")"
  # Readable by the unprivileged steps that follow even when the mock runs as root.
  $SUDO chmod a+r "$REHEARSAL_DIR/requests.jsonl" 2>/dev/null || true
  if grep -q '"ok", "::1"' "$ready"; then echo 1; else echo 0; fi > "$REHEARSAL_DIR/mock.v6"
}

stop_mock() {
  [ -f "$REHEARSAL_DIR/mock.pid" ] || return 0
  local pid; pid="$(cat "$REHEARSAL_DIR/mock.pid")"
  # `sudo python3` forks: kill the sudo-launched process and its child python.
  if [ "$OS" != windows ]; then
    local kids; kids="$(pgrep -P "$pid" 2>/dev/null || true)"
    $SUDO kill $kids "$pid" 2>/dev/null || true
  else
    kill "$pid" 2>/dev/null || true
  fi
  rm -f "$REHEARSAL_DIR/mock.pid"
}

mock_latest_hits() {
  grep -cF '"path": "/freenet/freenet-core/releases/latest"' "$REHEARSAL_DIR/requests.jsonl" 2>/dev/null || true
}

# One probe request; succeeds only if the MOCK logged it. The real GitHub
# answers releases/latest with the same redirect whenever the target is the
# current latest release, so the response alone does not prove the redirect.
probe_once() {
  local before out i
  before="$(mock_latest_hits)"
  out="$(curl -sS "$@" -o /dev/null -w '%{http_code} %{redirect_url}' \
    "https://github.com/$REPO/releases/latest" 2>&1)" || { echo "curl: $out"; return 1; }
  # The mock logs after writing the response, so allow it a moment.
  for i in $(seq 1 10); do
    if [ "$(mock_latest_hits)" -gt "${before:-0}" ]; then echo "$out"; return 0; fi
    sleep 0.2
  done
  echo "answered '$out' but not by the mock"
  return 1
}

probe_redirect() {
  # Proves the redirect and the trust anchor before any node runs: if this
  # fails, a red result would say nothing about the updater. The hosts change
  # can take a moment to reach the resolver (seen on macOS, where a probe
  # reached the real GitHub), so retry with a cache flush; the node is started
  # only once the mock itself has answered.
  local extra=() out="" i
  # schannel cannot check revocation for a private CA.
  [ "$OS" = windows ] && extra=(--ssl-no-revoke)
  for i in $(seq 1 20); do
    out="$(probe_once ${extra[@]+"${extra[@]}"} --cacert "$REHEARSAL_DIR/tls/ca.crt")" && break
    log "probe attempt $i: $out; flushing the resolver cache and retrying"
    flush_dns
    sleep 3
    out=""
  done
  [ -n "$out" ] || fail "the hosts redirect never reached the mock"
  log "probe: $out (served by the mock)"
  [ "$out" = "302 https://github.com/$REPO/releases/tag/$TARGET_TAG" ] \
    || fail "the mock answered '$out', expected the redirect to $TARGET_TAG"
  # Same request through the OS store alone (no --cacert), which is what the
  # node reads: Linux curl uses the bundle update-ca-certificates writes and
  # Windows curl uses schannel (the Root store). On macOS the node itself is
  # the check.
  if [ "$OS" != macos ]; then
    out="$(probe_once ${extra[@]+"${extra[@]}"})" \
      || fail "the throwaway CA is not trusted through the OS store: $out"
    log "probe via the OS trust store: $out"
  fi
}

linux_user_env() {
  XDG_RUNTIME_DIR="/run/user/$(id -u)"
  export XDG_RUNTIME_DIR
  export DBUS_SESSION_BUS_ADDRESS="unix:path=$XDG_RUNTIME_DIR/bus"
}

start_service() {
  if [ "$OS" = linux ]; then
    # A headless runner has no user manager until lingering is on; the
    # installer would enable it itself, but it needs the manager running now.
    $SUDO loginctl enable-linger "$(id -un)" || fail "enable-linger failed"
    linux_user_env
    local i
    for i in $(seq 1 50); do [ -S "$XDG_RUNTIME_DIR/bus" ] && break; sleep 0.2; done
  fi
  # Output goes to a file, never a pipe: on Windows `service start` spawns the
  # detached wrapper, which inherits the handle, so a reader of a pipe would
  # wait for EOF as long as the node runs.
  log "freenet service install ($OLD_VERSION)"
  local rc=0
  "$BIN" service install </dev/null >"$REHEARSAL_DIR/service-install.out" 2>&1 || rc=$?
  cat "$REHEARSAL_DIR/service-install.out"
  [ $rc = 0 ] || fail "freenet service install failed (exit $rc)"
  log "freenet service start"
  "$BIN" service start </dev/null >"$REHEARSAL_DIR/service-start.out" 2>&1 || true
  cat "$REHEARSAL_DIR/service-start.out"
}

node_pids() {
  if [ "$OS" = windows ]; then
    local out; out="$(tasklist.exe //FI "IMAGENAME eq freenet.exe" //NH 2>/dev/null || true)"
    [[ "$out" == *freenet.exe* ]] && echo freenet.exe
  else
    pgrep -f "$BIN" 2>/dev/null || true
  fi
}

kill_nodes() {
  if [ "$OS" = windows ]; then
    taskkill.exe //F //IM freenet.exe >/dev/null 2>&1 || true
  else
    # shellcheck disable=SC2046
    $SUDO kill -9 $(node_pids) 2>/dev/null || true
  fi
}

stop_service() {
  local uninstall_rc=0
  if [ -e "$BIN" ]; then
    [ "$OS" = linux ] && linux_user_env
    log "teardown: service stop"
    bounded 60 "$BIN" service stop </dev/null >>"$REHEARSAL_DIR/teardown.out" 2>&1 || true
    log "teardown: service uninstall"
    bounded 60 "$BIN" service uninstall </dev/null >>"$REHEARSAL_DIR/teardown.out" 2>&1 || uninstall_rc=$?
    cat "$REHEARSAL_DIR/teardown.out" 2>/dev/null
  fi
  # The hosts file and CA are restored next; a node still running then could
  # update from the real GitHub or send telemetry. Make sure none is left,
  # including one a supervisor respawns after the first kill.
  local attempt left killed=0
  for attempt in 1 2 3; do
    left="$(node_pids | tr '\n' ' ')"
    [ -n "${left// /}" ] || break
    log "teardown: node process(es) still running ($left); killing (attempt $attempt)"
    kill_nodes
    killed=1
    sleep 2
  done
  # A supervisor still loaded (uninstall timed out, or a node had to be
  # killed) restarts after its throttle (launchd: 10 s), so look again past
  # that, a few times, and warn only if one is still running at the end.
  if [ $killed = 1 ] || [ "$uninstall_rc" = 124 ]; then
    for attempt in 1 2 3; do
      sleep 12
      left="$(node_pids | tr '\n' ' ')"
      [ -n "${left// /}" ] || { log "teardown: no node process left (re-check $attempt)"; return 0; }
      log "teardown: node respawned ($left); killing again"
      kill_nodes
    done
    # Respawned on every re-check: a supervisor is still loaded, and killing
    # alone cannot outlast it. Say so; the node may run briefly after the
    # hosts file and CA are restored (the runner is discarded after the job).
    printf '::warning::a supervisor keeps respawning the node; it may run after teardown\n' >&2
  fi
}

marker_field() {
  sed -n "s/.*\"$1\"[[:space:]]*:[[:space:]]*\"\([^\"]*\)\".*/\1/p" "$STATE_DIR/update_probation.json" 2>/dev/null | head -n 1
}
marker_version() { marker_field new_version; }

# Where the TARGET binary announced committing its probation, as "file: line".
# Only text logs are searched: the state dir also holds known_good_binary, a
# copy of the old executable whose string table contains both phrases. Each
# match must name the target version, so no other version's line counts.
commit_evidence() {
  local target="$1" d hits="$REHEARSAL_DIR/commit-hits.txt"
  : > "$hits"
  for d in "${LOG_DIRS[@]}"; do
    [ -d "$d" ] && grep -rHaF --include='*.log' -- "Auto-update probation passed" "$d" >> "$hits" 2>/dev/null
  done
  if [ "$OS" = linux ]; then
    journalctl --user -u freenet --no-pager -o cat 2>/dev/null > "$REHEARSAL_DIR/journal.txt" || true
    $SUDO journalctl _UID="$(id -u)" --no-pager -o cat 2>/dev/null >> "$REHEARSAL_DIR/journal.txt" || true
    grep -HaF -- "Freenet $target: post-update probation passed" "$REHEARSAL_DIR/journal.txt" >> "$hits" 2>/dev/null
  fi
  # Tracing form carries version="X"; the stderr form names it in the text.
  grep -aF -e "version=\"$target\"" -e "Freenet $target: post-update" "$hits" 2>/dev/null | head -n 1
}

mock_served() {
  # 200 GET of a path under the target's download prefix.
  local n
  n="$(grep -F "\"path\": \"/$REPO/releases/download/$TARGET_TAG/$1\"" "$REHEARSAL_DIR/requests.jsonl" \
    | grep -cF '"status": 200')"
  [ "${n:-0}" -gt 0 ]
}

cmd_run() {
  : "${OLD_VERSION:?}" "${TARGET_TAG:?}"
  local target="${TARGET_TAG#v}"
  [ -s "$REHEARSAL_DIR/asset-names.txt" ] || fail "asset-names.txt missing (download step)"
  [ -f "$REHEARSAL_DIR/assets/$(archive_name)" ] || fail "target archive $(archive_name) was not downloaded"
  make_certs
  trust_ca
  start_mock
  redirect_hosts "$(cat "$REHEARSAL_DIR/mock.v6")"
  probe_redirect
  wc -l < "$REHEARSAL_DIR/requests.jsonl" | tr -d ' ' > "$REHEARSAL_DIR/requests.at-start"
  start_service

  log "waiting up to ${WAIT_SECS}s for $OLD_VERSION to install $target and commit probation"
  local deadline=$((SECONDS + WAIT_SECS)) saw_marker=0 v
  while [ $SECONDS -lt $deadline ]; do
    v="$(marker_version)"
    if [ -n "$v" ]; then
      if [ "$v" = "$target" ]; then
        if [ $saw_marker = 0 ]; then
          local prev; prev="$(marker_field previous_version)"
          [ "$prev" = "$OLD_VERSION" ] \
            || fail "probation marker records previous_version '$prev', expected $OLD_VERSION (the old binary did not perform this update)"
          log "probation armed for $v by $prev ($((SECONDS))s)"
        fi
        saw_marker=1
      else
        fail "probation marker names '$v', expected $target"
      fi
    elif [ $saw_marker = 1 ]; then
      log "probation marker cleared ($((SECONDS))s)"
      break
    fi
    if [ -f "$STATE_DIR/known_bad_version" ]; then
      fail "the updater pinned $(cat "$STATE_DIR/known_bad_version") as known-bad (a rollback happened)"
    fi
    sleep 5
  done
  [ $saw_marker = 1 ] || fail "no update to $target was installed within ${WAIT_SECS}s (no probation marker appeared)"
  [ -z "$(marker_version)" ] || fail "probation for $target was not committed within ${WAIT_SECS}s"

  # The marker is also deleted when a node discards a stale one, which is not a
  # commit: require the commit announcement itself.
  local i evidence=""
  for i in $(seq 1 12); do
    evidence="$(commit_evidence "$target")"
    [ -n "$evidence" ] && break
    sleep 5
  done
  [ -n "$evidence" ] || fail "probation marker cleared but $target logged no commit announcement"
  log "commit announced: $evidence"

  local got; got="$("$BIN" --version 2>&1 | sed -n 's/^Freenet version: \([^ ]*\).*/\1/p' | head -n 1)"
  [ "$got" = "$target" ] || fail "installed binary reports '$got', expected $target"
  [ ! -f "$STATE_DIR/known_bad_version" ] || fail "known-bad pin present after the update"

  # The OLD node's update check must have asked the mock which release is
  # latest: while the target is the current latest release, the real GitHub
  # gives the identical answer. Only checks logged after the service started
  # and before the archive was first downloaded count; the updated binary
  # makes its own later checks with the same user agent.
  local node_checks
  node_checks="$("$PY" -I "$SCRIPT_DIR/count_node_checks.py" "$REHEARSAL_DIR/requests.jsonl" \
    "$(cat "$REHEARSAL_DIR/requests.at-start")" "$TARGET_TAG" "$(archive_name)")" \
    || fail "could not read the mock's request log"
  [ "${node_checks:-0}" -gt 0 ] || fail "the old node's update check never reached the mock before the download"
  log "old node update checks answered by the mock before the download: $node_checks"
  mock_served SHA256SUMS.txt && mock_served "$(archive_name)" || fail "the mock did not serve SHA256SUMS.txt and $(archive_name): the update did not come through it"
  # Every rehearsable release (0.2.172+) verifies the signature set.
  mock_served SHA256SUMS.txt.sigset || fail "SHA256SUMS.txt.sigset was not fetched from the mock"
  grep -qF "\"path\": \"/repos/$REPO/releases/tags/$TARGET_TAG\"" "$REHEARSAL_DIR/requests.jsonl" \
    || log "note: the asset list was not fetched from the mocked API (releases after 1.0.3 use direct URLs only)"

  if [ "$OS" = linux ]; then
    systemctl --user is-active --quiet freenet || fail "the freenet user service is not active after the update"
  fi
  "$BIN" service status </dev/null >"$REHEARSAL_DIR/service-status.out" 2>&1 || true
  cat "$REHEARSAL_DIR/service-status.out"

  log "PASS: $OLD_VERSION -> $target on $OS ($(triple)); requests served:"
  grep -o '"path": "[^"]*", "status": [0-9]*' "$REHEARSAL_DIR/requests.jsonl" | sort | uniq -c
}

cmd_teardown() {
  stop_service
  log "teardown: mock"
  stop_mock
  log "teardown: hosts"
  restore_hosts
  log "teardown: CA"
  untrust_ca
  log "teardown done"
}

cmd_collect() {
  mkdir -p "$REHEARSAL_OUT"
  local d
  local f dest
  # Logs and small state files only: the state dir also holds a copy of the
  # old binary, which is not worth uploading.
  for d in "${LOG_DIRS[@]}"; do
    [ -d "$d" ] || continue
    dest="$REHEARSAL_OUT/$(basename "$(dirname "$d")")-$(basename "$d")"
    mkdir -p "$dest"
    find "$d" -maxdepth 2 -type f \( -name '*.log' -o -name '*.json' -o -name 'known_bad_version' \) \
      -exec cp {} "$dest/" \; 2>/dev/null
  done
  for f in requests.jsonl mock.out mock.ready service-install.out service-start.out service-status.out teardown.out journal.txt commit-hits.txt resolver-on-failure.txt hosts.orig; do
    [ -f "$REHEARSAL_DIR/$f" ] && cp "$REHEARSAL_DIR/$f" "$REHEARSAL_OUT/" 2>/dev/null
  done
  if [ "$OS" = linux ]; then
    $SUDO journalctl _UID="$(id -u)" --no-pager > "$REHEARSAL_OUT/journal-user.txt" 2>/dev/null || true
  fi
  [ -d "$STATE_DIR" ] && ls -la "$STATE_DIR" > "$REHEARSAL_OUT/state-dir.txt" 2>&1
  $SUDO chmod -R a+rX "$REHEARSAL_OUT" 2>/dev/null || true
  return 0
}

case "${1:-}" in
  asset-patterns) cmd_asset_patterns ;;
  install-old) cmd_install_old ;;
  run) cmd_run ;;
  teardown) cmd_teardown ;;
  collect) cmd_collect ;;
  *) echo "usage: $0 asset-patterns|install-old|run|teardown|collect" >&2; exit 2 ;;
esac
