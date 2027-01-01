# Release-agent deployment

> **gw2 has no release-agent.** It runs on vega.freenet.org as
> `freenet-gw2.service` (:31338), and `freenet-gw2-update.timer` there checks for
> a new release every 10 minutes. It installs one 20 minutes after finding it, so
> that gw2 does not restart together with gw1 (#6336). Do not run `install.sh`
> for it. Setup: [gw2 on vega](#gw2-on-vega).


Per-gateway install steps for `freenet-release-agent`. Tracked in
[#4073](https://github.com/freenet/freenet-core/issues/4073).
Companion files live in [`scripts/release-agent/`](../scripts/release-agent/).

This doc covers **what's not in `install.sh`**: the parts that need human
judgement (DNS, firewall rules on cloud-hosted gateways, secret rotation,
dry-run validation).

## Architecture recap

```
GitHub Actions runner
        │  HTTPS POST /update
        │  X-Signature: HMAC-SHA256(body, secret)
        ▼
update.<host>.locut.us       ←─── DNS A record to gateway's public IP
        │
        │  TLS termination (Let's Encrypt via Caddy)
        ▼
Caddy on gateway → 127.0.0.1:9876
        │
        ▼
freenet-release-agent (as freenet-update user)
        │  verify HMAC, clock-skew, version-pin, rate-limit
        │  cross-check target == GitHub /releases/latest
        ▼
sudo -n /usr/local/bin/gateway-auto-update.sh --force --target-version vX.Y.Z
        │  (sudoers entry NOPASSWD-allows this exact prefix; the
        │   trailing `*` is a sudoers wildcard for the version value)
        ▼
fetches release binary, replaces /usr/local/bin/freenet, restarts service
```

The privilege boundary is the sudoers entry, not the agent. Even if the
agent is fully compromised, it can only invoke
`gateway-auto-update.sh --force --target-version <value>` where `<value>`
is constrained by **two independent regex checks**: the agent parses it
via `semver::Version::parse` before forwarding, and the script
re-validates with a strict `^[0-9]+\.[0-9]+\.[0-9]+...$` regex on entry.

Note: the sudoers `*` wildcard matches *any* characters including
whitespace (per `man 5 sudoers`); the safety comes from the dual regex
validation in the agent and script, not from sudoers alone. Do NOT
loosen either validation site.

### River announcement path (nova only)

```
GitHub Actions runner (release-announce.yml)
        │  HTTPS POST /announce/river
        │  X-Signature: HMAC-SHA256(body, secret)
        ▼
update.nova.locut.us → Caddy → 127.0.0.1:9876
        │
        ▼
freenet-release-agent (as freenet-update)
        │  verify HMAC, clock-skew; length+NUL check on message
        │  rate-limit: 1 announcement / minute
        ▼
sudo -n -u ian /usr/local/bin/announce-to-river.sh "<message>"
        │  (sudoers: `freenet-update ALL=(ian) NOPASSWD: ...`)
        ▼
cargo run -p riverctl message send <ROOM_VK> "<message>"
   (built from the dedicated worktree RIVER_SRC_DIR, refreshed to origin/main)
   via local Freenet node at http://127.0.0.1:7509/
```

`announce-to-river.sh` never builds riverctl from a human's River checkout. On
each run it takes a lock (`$RIVER_SRC_DIR.lock`, via `flock`; a missing
`flock` binary is reported as such), fetches, and checks out RIVER_REF in a
detached worktree it owns. The worktree is created at a unique `$RIVER_SRC_DIR.new.XXXXXX` and
moved into place after a marker file (`.river-announce-worktree`) is written,
so ownership is always recorded. It refuses any non-empty directory, or any
checkout, that lacks the marker; an existing EMPTY directory is accepted and
filled. Leftover `.new.*` directories are removed only if they carry the marker. It never prunes other worktree registrations of `RIVER_REPO`. Settings, via the unit's `Environment=` or
`/etc/freenet-release-agent/announce.env`:

| Variable | Default | Meaning |
|---|---|---|
| `RIVER_REPO` | `$HOME/code/freenet/river/main` | River git repo to fetch through and add the worktree to. Its checkout and branch are never touched. A legacy `RIVER_DIR` is read as this when `RIVER_REPO` is unset. |
| `RIVER_SRC_DIR` | `$HOME/.cache/river-announce-src` | The build worktree. Created and owned by the script; the first run does a cold riverctl build (about 3 minutes, `RIVER_BUILD_TIMEOUT` 1800s) and keeps a cargo `target/` here. |
| `RIVER_REF` | `origin/main` | What to build. A failed fetch is logged at ERROR and the last fetched ref is used. |

The release agent does not time the announce script out after its first second
(it only checks for an early failed exit), so the cold build does not hit an
agent-side limit. The flip side: a failure after that first second (a refused
directory, an unresolvable ref, a lock timeout, a build failure) is logged by the
script (journal) but is not reported back to the agent, so read the announce log
if an announcement does not appear. A failed fetch is not fatal: it is logged as
`ERROR: git fetch ... failed` and the last fetched ref is built.

This endpoint is **opt-in via config** (`river_announce_command` and
`river_announce_user` in `config.toml`). Gateways without a local
Freenet node + room signing key leave both fields blank;
`POST /announce/river` returns 503 there.

## GitHub Actions secrets

The end-to-end pipeline needs these repository secrets (set with
`gh secret set <name> --repo freenet/freenet-core`):

| Secret | Used by | Source |
|---|---|---|
| `RELEASE_AGENT_HMAC_NOVA` | `gateway-update.yml` + `release-announce.yml` | nova's `/etc/freenet-release-agent/hmac.key` (echoed once by `install.sh`) |
| `MATRIX_HOMESERVER_URL` | `release-announce.yml` | e.g. `https://matrix.org` |
| `MATRIX_ACCESS_TOKEN` | `release-announce.yml` | Matrix bot user's access token (from `Settings → Help & About → Advanced → Access Token`) |

The Matrix announcement job is a no-op (with a workflow warning) if
the Matrix secrets are absent — useful while bootstrapping.

## Prerequisites per gateway

1. **`gateway-auto-update.sh` and `deploy-local-gateway.sh` installed at
   `/usr/local/bin/`**, root:root 0755, in a directory only root can write
   (the updater runs the deploy script from its own directory, as root).
   `install.sh` installs both from the checkout it runs from and aborts if
   `/usr/local/bin` is writable by anyone but root. **Nothing updates them
   automatically**: after a change to either script merges, refresh both on
   each gateway from an up-to-date `main` checkout, by re-running `install.sh`
   (or `scripts/install-auto-update.sh`), or by hand:
   `sudo install -m 0755 -o root -g root scripts/gateway-auto-update.sh
   scripts/deploy-local-gateway.sh /usr/local/bin/`.
2. **`curl`, `jq` and coreutils.** `gateway-auto-update.sh` checks the signatures
   of each release with the installed freenet, or with a pinned release that it
   downloads if that one cannot ([details](RELEASING.md#the-pinned-release-verifier)).
3. **Caddy** (or another TLS terminator) already running and serving
   `*.locut.us`. Caddyfile snippet in
   [`scripts/release-agent/Caddyfile.snippet`](../scripts/release-agent/Caddyfile.snippet).
4. **DNS A record** for `update.<host>.locut.us` pointing at the
   gateway's public IP. Create this before `install.sh` runs so Caddy can
   acquire the cert.
5. **Inbound TCP/443 reachable** from GitHub Actions runners. See [Firewall
   notes per host](#firewall-notes-per-host) below.

## Install procedure

On the gateway, as root:

```bash
# 1. Copy a freshly cross-compiled freenet-release-agent binary alongside
#    install.sh. Suggested: scp from a workstation where
#    `cargo build --release -p freenet-release-agent` just finished.
scp target/release/freenet-release-agent <gateway>:/tmp/

# 2. Run the installer with the gateway's short tag (used for the Caddy
#    vhost: nova → update.nova.locut.us).
cd /path/to/freenet-core/scripts/release-agent/
cp /tmp/freenet-release-agent ./freenet-release-agent
sudo bash install.sh nova           # one agent per HOST, not per gateway process
```

`install.sh` is idempotent — re-running won't overwrite an existing
`/etc/freenet-release-agent/config.toml` or `hmac.key`. To rotate a
secret intentionally, see [Rotating the HMAC secret](#rotating-the-hmac-secret).

After install:

```bash
# Append the Caddyfile snippet printed by the installer into your Caddy
# config (e.g. /etc/caddy/conf.d/freenet-release-agent.conf if your
# Caddyfile imports conf.d/*), then:
sudo systemctl reload caddy

# Verify the agent is up:
curl https://update.<host>.locut.us/healthz
# → "ok"

curl https://update.<host>.locut.us/version
# → {"version":"0.2.56", ...} from the installed freenet binary

# Verify dry-run is on (it should be; that's the install default):
sudo grep ^dry_run /etc/freenet-release-agent/config.toml
# → dry_run = true
```

## Secret handling

The HMAC secret is the only authentication for `/update`. Treat it like an
SSH key.

- Generated by `install.sh` via `openssl rand -hex 32` (256-bit).
- Stored at `/etc/freenet-release-agent/hmac.key`, mode `0640`,
  `root:freenet-update`.
- Echoed once at install time; **copy it immediately** into the matching
  GitHub Actions secret (suggested name: `RELEASE_AGENT_HMAC_<HOST>`,
  e.g. `RELEASE_AGENT_HMAC_NOVA`).
- The agent reads the secret **once at startup** and holds it in process
  memory for its lifetime. Rotation therefore requires a `systemctl
  restart freenet-release-agent` after writing the new key — without
  the restart, the next GitHub Actions run will 401 with the new secret
  while the agent still verifies against the old one.

### Rotating the HMAC secret

1. On the gateway: `sudo openssl rand -hex 32 | sudo tee
   /etc/freenet-release-agent/hmac.key`. Re-set perms if `tee` widened
   them: `sudo chmod 0640 /etc/freenet-release-agent/hmac.key && sudo
   chown root:freenet-update /etc/freenet-release-agent/hmac.key`.
2. `sudo systemctl restart freenet-release-agent` to pick up the new key.
   The agent reads the secret at startup, so the rotation does not take
   effect until restart.
3. Update the GitHub Actions secret immediately. Between steps 2 and 3,
   the next workflow run will 401.
4. Smoke-test with the signing snippet from
   [`scripts/release-agent/README.md`](../scripts/release-agent/README.md).

## Firewall notes per host

### nova (self-hosted)

`ufw allow 443/tcp` if not already open for the existing Caddy vhosts.
No cloud SG to deal with. Recommended source restriction:
**leave open**, rely on HMAC. GitHub Actions IP ranges are too large
(~3000 CIDRs from `https://api.github.com/meta`) and rotate weekly, so
narrowing the SG creates more breakage than it prevents.

### vega (AWS EC2) — RETIRED September 2026

Retired in #5540 and no longer a rollout target: out of the release matrix,
out of `release.sh`, and `RELEASE_AGENT_HMAC_VEGA` is unused. Its
deployment-specific files (a Caddyfile that served the agent on `:8443`
because ghostkey-api owned `:80`/`:443`, and a certbot deploy hook that
re-applied cert group ownership) were deleted with it. If another host ever
needs that shape, recover them from git history (`git log --diff-filter=D --
scripts/release-agent/Caddyfile.vega.snippet`).

For a cloud host, if you want a tighter security group, the alternative
is a fronting Caddy on a known-IP host that the SG allows in, with the
agent's port only reachable through it. Adds operational complexity; not recommended for
Phase 1.

## Dry-run validation checklist

Before flipping `dry_run = false` on a gateway, complete the following
**against at least one real release** done via the existing
`scripts/release.sh` flow:

- [ ] Agent has been running for ≥ 24h with no restarts
  (`systemctl status freenet-release-agent`)
- [ ] `journalctl -u freenet-release-agent --since "1 day ago" | grep
  -E "ERROR|panic"` is empty
- [ ] At least one signed `POST /update` from a workstation returned
  `200 {"dry_run": true}` and logged `dry-run: would invoke …`
- [ ] At least one **wrong-signature** request returned `401` (verify
  via journal that the failure was logged)
- [ ] At least one **downgrade attempt** (target version < installed)
  returned `403`
- [ ] At least one **already-on-target** request returned `200 {"no_op":
  true}`
- [ ] After a real release: the version in
  `/etc/freenet-release-agent/hmac.key`'s host now matches the new
  freenet binary (via `/version` endpoint), confirming the agent saw
  the actual upgrade event from journald

## Flipping dry-run off

Once the checklist above passes:

```bash
sudo sed -i 's/^dry_run = true$/dry_run = false/' \
    /etc/freenet-release-agent/config.toml
sudo systemctl restart freenet-release-agent
sudo systemctl status freenet-release-agent
```

Verify with a signed request: the response should now return
`202 {"spawned": true}` instead of `200 {"dry_run": true}`, and
`journalctl -u freenet-release-agent -f` should show the sudo
invocation.

**Do nova first, leave any other gateway in dry-run** until nova has driven a
successful production update via the workflow at least once.

## Uninstalling

```bash
sudo systemctl disable --now freenet-release-agent.service
sudo rm -f /etc/systemd/system/freenet-release-agent.service \
           /etc/sudoers.d/freenet-release-agent \
           /usr/local/bin/freenet-release-agent
sudo systemctl daemon-reload
# Optional: also remove the user and config dir
sudo userdel freenet-update
sudo rm -rf /etc/freenet-release-agent
# Remove the Caddyfile vhost block, reload Caddy.
```

The `gateway-auto-update.sh` script is left in place — it predates the
agent and is used by the existing release flow.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `curl /healthz` connection refused | Agent not running. `systemctl status freenet-release-agent` and `journalctl -u freenet-release-agent`. |
| `401` on every request | Secret mismatch between gateway and GitHub Actions. Re-paste the secret. |
| `401` only on slow runners | `clock_skew_tolerance_seconds` too tight. Default 300s should be safe; bump to 600 if the runner's clock drifts. |
| `403` from `/update` with `refusing to downgrade` | Workflow targeted an older version than what's installed. Expected if a hotfix landed out-of-order. |
| `403` with `does not match GitHub latest` | GitHub still showed the previous release, which can last a few minutes after publication (longer on the release page redirect than on the API); the workflow retries. If it persists, the release isn't tagged `latest` yet (pre-release flag still set): wait for the `release.yml` workflow to finalize. |
| `409` from `/update` | An update is already in flight on this gateway (overlapping/duplicate POST). The in-flight guard rejected the duplicate to prevent the #4271 double-stop. NOT a failure — the in-progress update is the one that applies; `gateway-update.yml` logs a `::notice::` and proceeds to the verify step. |
| `429` from `/update` | Rate-limited: another update was accepted within `rate_limit_seconds` (default 600). The recent update is in effect; the workflow treats this as non-fatal and proceeds to verify. |
| `502` | The gateway could not learn the latest release from GitHub, neither from the API (unreachable, or its hourly allowance for this IP address is used up) nor from the release page redirect. Transient — workflow will retry. |
| `500` after flipping `dry_run=false` | `sudo -n` rejected the invocation. `sudo -l -U freenet-update` should show the sudoers entry. If not, re-run `visudo -c -f /etc/sudoers.d/freenet-release-agent`. |
| Caddy can't get a cert | DNS A record not propagated yet, or Caddy not reachable on 80/tcp for the ACME HTTP-01 challenge. |

For anything else: `journalctl -u freenet-release-agent --since "10 min ago"`.

## gw2 on vega

From a checkout on vega, as root:

```bash
install -d /opt/freenet-gw2
install -d -o freenet -g freenet -m 0750 /srv/freenet-gw2
install -m 0755 scripts/gateway-auto-update.sh scripts/deploy-local-gateway.sh /opt/freenet-gw2/
install -m 0644 scripts/release-agent/freenet-gw2{,-update}.service \
    scripts/release-agent/freenet-gw2-update.timer /etc/systemd/system/
systemctl daemon-reload
ufw allow 31338/udp comment 'Freenet gateway 2'
```

Put the release binary at `/opt/freenet-gw2/freenet`. `/srv/freenet-gw2` holds
`config/`, `data/`, `logs/`, `public.gw1.pem` and the private key
`gw2.x25519.pem` (mode 0600, owner `freenet`). Copy `data/` only while the old
gateway is stopped: a database copied while in use does not open, and the node
then exits at every start.

**Never run two machines with that key.** Stop and disable the old one,
remove its unit and take the key off it first. On nova, also remove
`freenet-gateway-stagger.service` and `freenet-gateway-stagger-alert.service`:
the update of gw1 queues the first, which starts `freenet-gateway-2` even if it is
disabled. Run `systemctl daemon-reload` there. Then, on the new machine,
`systemctl enable --now freenet-gw2.service freenet-gw2-update.timer`, and point
`gw2.freenet.org` at its address.
