# Who can reach the client API

The node's **client API** is the local HTTP/WebSocket surface that applications
talk to: contract reads and writes, subscriptions, delegate messages, the
dashboard. It is fully privileged. Anything that can reach its address and port
can read and modify this node's contract state, its identities, and its key
material. There is no per-connection authentication in front of it.

So the only question that matters is **which hosts can open a socket to it**,
and that is what this page is about.

## The default

**Loopback, in both operation modes.** A node answers the client API on
`127.0.0.1` and `[::1]` only, so applications running on the same machine work
and nothing else can connect.

This is deliberately not tied to `--mode`. Running as a network peer is a
statement about the overlay — that this node routes, stores and forwards for
others. It says nothing about wanting the machine's control API driveable by
whoever else is on the wifi. Earlier releases conflated the two and defaulted
network-mode nodes to every interface.

## Serving clients on other machines

Pick the narrowest option that fits.

| Situation | Flag |
| --- | --- |
| A browser or `riverctl` on another machine on your LAN | `--ws-api-address ::` |
| Only one interface should answer | `--ws-api-address 192.0.2.10` |
| A VPN overlay you control (Tailscale, WireGuard) | `--allowed-source-cidrs 100.64.0.0/10` |
| A reverse proxy on **this** machine | nothing — loopback already works; add `--allowed-host your.domain` so the proxy's `Host` header is accepted |
| A reverse proxy on **another** machine | `--ws-api-address ::` **and** `--allowed-host your.domain` |
| A forwarder on **this** machine that keeps the client's `Host` (`ssh -g -L`, socat) | `--allowed-host <LAN IP>:<forwarded port>`, the exact `Host` clients send, since a loopback bind does not allow the machine's LAN IP by default |

Every option that lets clients in without a proxy or forwarder on this machine
comes with the limits described in
[What does not work beyond loopback](#what-does-not-work-beyond-loopback). When
you can, tunnel to loopback instead: `ssh -L 7509:127.0.0.1:7509 <node>`, or
`kubectl port-forward` for a node in Kubernetes.

`--allowed-source-cidrs` widens the bind on its own, in network mode. It is
inert on a loopback socket — a non-private source can never reach `::1` — so
setting it can only have been meant as "serve non-local clients". Note what it
does *not* do: it never narrows anything. Loopback and the whole of RFC1918 /
IPv6 ULA are always accepted, and this flag adds to that list. Its net effect on
its own is "listen everywhere, accept the entire local network, plus this
range".

`--allowed-host` does **not** widen the bind. It is a `Host` header allowlist,
and it works perfectly on a loopback socket, which is where a same-host reverse
proxy talks to the node. That is also the only arrangement in which hosted
mode's per-user tokens are honoured at all.

A reverse proxy must pass the browser's `Host` header through unchanged
(Caddy does by default; nginx needs `proxy_set_header Host $http_host;`,
Apache `ProxyPreserveHost On`). Behind a proxy, a browser's WebSocket is
accepted only when its `Origin` matches the `Host` the node sees, so a proxy
that rewrites `Host` to `127.0.0.1:7509` gets every browser connection
refused. The node also refuses to serve web app and dashboard pages for a
`Host` it does not recognise.

`--allowed-host` must match what the browser sends, including the port when the
address has one other than 443 or 80. Repeat the flag for several hosts;
`FREENET_ALLOWED_HOST` holds one.

**A login on the proxy stops web apps from loading.** The browser runs an app in
a sandboxed frame and fetches its scripts without the page's credentials, so a
proxy that demands HTTP basic auth or a session cookie refuses them, and only the
dashboard works. (With basic auth even that needs the proxy to drop the
`Authorization` header, which the node otherwise rejects as malformed; in Caddy,
`header_up -Authorization`.) To limit who reaches the proxy, do it below HTTP, for
example with a VPN or a firewall rule.

## What does not work beyond loopback

On a node that is not in hosted mode, a client whose connection does not arrive
over loopback can load pages and can read and change contracts, but:

- **Delegates get no app identity.** The node does not tell a delegate which app
  is calling, so a delegate that keeps data per app refuses or finds nothing.
  River lets you create a room and then cannot load it in a new browser session.
- **Permission prompts** cannot be shown or answered.
- **Native app approvals** (see [Native app grants](#native-app-grants)), and the
  same approvals for browser extensions, are refused.
- **Delegate removal** is refused.
- **Some dashboard actions** are refused: importing data, and changing the
  bandwidth limit or the telemetry setting.

This is deliberate. The API has no login, so a remote caller could claim to be
any app. It applies to private and pod network addresses too, and no flag turns
it off. What counts is the address the node sees: a tunnel or proxy that ends on
the node's own machine connects over loopback and avoids the limits. App
approvals are stricter, and are also refused when a request carries a proxy's
forwarding headers or a `Host` that is not loopback.

## Keep the flag in the invocation

A node persists its resolved configuration to `config.toml` (`local/config.toml`
under the config directory for `freenet local`) on every boot. That
means a wildcard or loopback `ws-api-address` sitting in that file is just as
likely to be the node's own past output as your choice, and the two are
indistinguishable by value. So those values are **re-derived on every boot**
rather than trusted, and the flag has to stay in whatever launches the node:

- **systemd** — `sudo systemctl edit freenet` (or the user unit) and add a
  drop-in overriding `ExecStart`. Do **not** hand-edit the generated unit file:
  that trips the installer's checksum, permanently marks the unit as
  user-modified, and opts the node out of every future unit-template change.
- **Docker** — `FREENET_WS_API_ADDRESS` in the compose `environment:` block.
- **By hand** — the flag on the command line, every time.

A **specific** address (`192.0.2.10`, `127.0.0.5`) is not a value this code ever
writes, so it is recognised as your choice and preserved untouched.

## Environment variables

These are read as an alternative to the flags, and all three are namespaced:

- `FREENET_WS_API_ADDRESS`
- `FREENET_ALLOWED_HOST`
- `FREENET_ALLOWED_SOURCE_CIDRS`

They were previously `WS_API_ADDRESS`, `ALLOWED_HOST` and
`ALLOWED_SOURCE_CIDRS`. Unnamespaced names that decide whether a privileged API
listens beyond the machine are too easy to set by accident in a shared
container, a CI runner, or a systemd environment. A leftover old-style variable
is reported at startup rather than silently ignored.

## What the node tells you at startup

Three messages, all after the logger is up:

- **The bind was re-derived and narrowed.** Fires once, on the first boot after
  upgrading a node that had been binding every interface. This is the only
  notice you get that clients on other machines have just lost access.
- **The bind was re-derived and widened.** Your config named a loopback address,
  and `--allowed-source-cidrs` widened past it. Said loudly because the socket
  ended up more exposed than the file it replaced.
- **Exposure warning.** The API is reachable from beyond this machine, on a
  node where connections share one namespace (hosted mode off, or a bind that
  hosted mode does not expect). Fires
  for a non-loopback bind, and for `--allowed-host` on a loopback bind with
  hosted mode off — a proxy terminates the connection itself, so every visitor
  arrives looking local and the source-IP filters cannot tell them apart. For a
  non-loopback bind with hosted mode off it also names
  [what does not work](#what-does-not-work-beyond-loopback).

## Rolling back

The narrowed `ws-api-address` stays in the node's `config.toml`. An older binary reads it
as an explicit choice, so a rolled-back node comes back loopback-only and has no
message explaining why. Nothing fails to parse — no key changed — but the
previous reachability is not restored automatically. Add `--ws-api-address ::`
to the invocation if you need it back.

## Hosted mode

`--hosted-mode` gives each connection presenting a `userToken` its own
delegate-secret namespace. A hosted node serves its client API only to a
connection that presents a user token: a WebSocket upgrade without one is
refused with 403. A hosted node also refuses the live import and the migration
pull-import, which are for a user's own node. A token is honoured only from a
loopback source carrying
`X-Forwarded-Proto: https`, so a hosted node belongs behind a same-host TLS
proxy on a loopback bind. A non-loopback bind is not what hosted mode expects,
and the exposure warning fires for one regardless.

A hosted node also requires the user token on the permission-prompt routes and
shows each user only their own prompts. `/permission/pending`,
`/permission/{nonce}/respond` and the permission WebSocket
`/permission/events/ws` take the token in the `X-Freenet-User-Token` header (the
WebSocket also accepts `?userToken=`, since a browser cannot set a header on a
WebSocket handshake), under the same loopback and `X-Forwarded-Proto: https`
rule; without it they answer 403. A prompt belongs to the user whose delegate
run raised it: another user's prompt is not listed, not sent, and answers 404
like an unknown one. On a hosted node every delegate run belongs to a user (a
client request runs under its connection's user, an inter-delegate message
under the originating user, and the node runs no delegate on its own), so a
prompt with no user is refused rather than shown to anyone. One user token holds
at most 8 pending prompts; the node-wide limit of 32 is shared by all tokens.
The legacy `/permission/events` stream, the standalone
`/permission/{nonce}` page, the capability-grant routes
(`/permission/grants`, `/permission/grants/revoke`, `/permission/apps`) and the
native app grant routes (`/v1/app-grants/*`, `/permission/native-grants`,
`/permission/native-grants/revoke`) are not served on a hosted node. A hosted
node has 4096 permission-socket slots shared by all users, of which one user
may hold 64. A tab that gets no slot polls `/permission/pending` with
exponential backoff from 3 seconds up to 30 seconds (with +/-20% jitter) while
visible, pauses fallback polling while hidden (reconciling immediately when the
tab becomes visible again), and after ten refusals in a row tries the socket
again only about every five minutes. In the same way up to 4096 connections, 128
of them from one user, can register with one delegate for the messages it sends
on its own, and up to 4096 connections, 256 of them from one user, can subscribe
to one contract. On a node that is not hosted these routes take no token and
keep the 30-second socket retry ceiling, while the backed-off and
visibility-paused `/permission/pending` fallback polling applies to all shell
tabs.

The token travels in the URL query on the two WebSockets (the app socket and
the permission socket), since a browser cannot set a header on a WebSocket
handshake. The node records full request URIs only at debug level, which
release builds compile out; configure the reverse proxy's access log to omit
query strings.

### Capacity

`--hosted-max-active-users N` caps the users active at once (distinct user
tokens with an open client-API connection; default 0, no cap). At the cap, a new
visitor's shell load gets a small busy page instead (HTTP 503, `Retry-After:
120`) linking to the Freenet install page and to the same app on the visitor's
own peer at `http://127.0.0.1:7509/...`. Users already connected keep working.
A visitor presenting a shell token the node registered for the same app (a
reload, an in-app navigation, or anyone holding such a token, connected or
not) is still served up to the connection cap, `N + max(N / 4, 1)`. A new
user's connection past that is closed with code 4401, which makes the shell
reload onto the busy page.

One client address may hold at most `N / 20` of the users (at least 4; IPv6
counted by /56), so one client cannot fill the cap with invented tokens. An
address at its share gets the busy page too, including a user of it who
reloads. Behind the reverse proxy the node learns the client's address from the
`X-Freenet-Client-IP` header, honoured only from loopback; the proxy must
overwrite it on every request (Caddy: `header_up X-Freenet-Client-IP
{client_ip}`; nginx: `proxy_set_header X-Freenet-Client-IP $remote_addr;`).
Without it, or with a value that is not one address (or two copies of it), the
per-address limit is off and the node logs a warning. If a CDN or another proxy
sits in front of yours, configure your proxy to take the client address from
it (Caddy: `trusted_proxies` and `client_ip_headers`); otherwise every visitor
shares the CDN's few addresses and the share caps the whole node. The share
also turns people away below the cap when many share one address (a campus, a
mobile carrier's NAT); the refusal log counts those separately (`*_by_source`).
An IPv6 /48 holds 256 /56s, so one holder of a /48 can still take up to 256
shares.

The cap is one pool for everything the node hosts, custom domains included.
Known limits: an idle open tab counts as active; at the connection cap, a
user who reloads gets the busy page (their open tabs keep working); a user
whose only connection drops at the connection cap can lose the slot before
reconnecting; the shell's recovery reload is limited to 3 a minute, so a
visitor whose reloads are already spent stays on a shell that does not
connect rather than reaching the busy page; a browser that loads the page and
opens its connection over different address families (IPv6 and IPv4) can be
admitted to the page and refused the connection; and on a custom domain a reload is not recognised as a returning
visitor, because the shell's token cookie is scoped to the `/v1/contract/web/`
path the browser does not show there (#6593).

On a loopback bind with hosted mode on, no exposure warning fires, including
when a reverse proxy is in front of the node: every client-API connection
there presents its own user token.

## Native app grants

A program on the node's own machine (for example a desktop app) can ask to
act as one web app's identity when it talks to delegates (#5264). It calls
`POST /v1/app-grants/request` and `GET /v1/app-grants/request/<id>`, the user
approves on `/v1/app-grants/approve/<id>` in the browser, and the program
receives a durable token. Grants are listed, and revoked, on the Apps and
permissions page (`/permission/native-grants`,
`/permission/native-grants/revoke`).

These routes sit behind the same layers as the rest of the client API: on a
non-loopback bind, the private-network source filter (`allowed-source-cidrs`)
and the `Host` checks (`allowed-host`) run first. On top of those, every grant
route is loopback-only: the connection must come from loopback, the `Host` must
name loopback (`localhost`, `127.0.0.1` or `[::1]`), and a request carrying a
forwarding header (`X-Forwarded-*`, `Forwarded`, `X-Real-IP`, `Via`,
`True-Client-IP`, `CF-Connecting-IP` or `X-Client-IP`) is refused. A local
program that reaches the node through an HTTP proxy is refused too. The
request and poll routes also refuse anything a browser sends (`Origin`,
`Sec-Fetch-*`), and approving needs the page's single-use nonce and an `Origin`
equal to the node's own. So widening `--ws-api-address`, `allowed-host` or
`allowed-source-cidrs` does not open the grant routes to other machines, and
they cannot be used through a reverse proxy that identifies itself with
forwarding headers. A proxy that adds none and rewrites `Host` to loopback is
indistinguishable from a local client, which is the same limit the shell-page
tokens have.

The node honours a grant token only from the `Authorization: Bearer` header of
a WebSocket upgrade, never from the `authToken` query parameter, and only on a
connection from loopback, with a loopback `Host` and no forwarding headers.
Only `sha256(token)` is stored. Request logs record paths only, never query
strings, and the request and approval ids in the grant routes' paths are
redacted.

Grants work in `freenet local` as well as on a network node; a hosted node
serves none. They persist across restarts in the redb store; a build without
the `redb` feature keeps them in memory and loses them on restart.

How a WebSocket connection presenting a token is closed when the node does not
accept the token:

| Close code | Meaning | What a native client should do |
|---|---|---|
| 4401 | The token names nothing: a stale page token, or an app grant that was revoked or never issued. | Discard the token and request a new grant. |
| 4403 | A header token this connection cannot use as a grant: not a local connection, a non-loopback `Host`, forwarding headers, or a node that serves no grants (hosted). | Keep the token; connect to the node directly over loopback. |
| 4503 | The node could not check the token right now (starting up, or a storage fault). | Keep the token and retry. |

A connection open when its grant is revoked is closed with 4401 and the reason
`app grant revoked`.

Approval does not protect against a malicious program already running as the
same user, which can open and answer the approval page itself.

## Browser extension grants

A browser extension cannot use the native routes: the browser sends
`Sec-Fetch-*` and usually `Origin` on its requests and cannot set an
`Authorization` header on a WebSocket. It asks for a grant on
`POST /v1/app-grants/extension-request` and polls
`POST /v1/app-grants/extension-request/<id>`, with an empty body, instead
(#6861). These two routes have the same loopback, `Host`, forwarding-header and
hosted-node refusals as the native ones, but require an `Origin` that is
exactly one extension's origin (`chrome-extension://<32-letter id>` or
`moz-extension://<uuid>`), and answer CORS, including the preflight, for that
origin only. One extension origin may have at most two requests waiting for
the user and two polls open. The approval page shows the extension's origin
next to the app, and the grant is bound to that origin and listed with it on
the Apps and permissions page. Extension grants count toward the same limit
as native grants.

Poll with POST, not GET. The node answers a GET poll the same way, but Chrome
and other Chromium browsers leave `Origin` off a GET from an extension that has
`host_permissions` for the node, so the node refuses it with 403 (#6938). They
send `Origin` on a POST, even an empty one.

Nodes 0.2.180 and 0.2.181 accept only GET on this route. They answer a POST
poll with a 405 that has no CORS headers, so an extension without host access
sees `fetch` fail with a network error, not a 405. An extension that supports
those nodes should try GET after either one; that works wherever the browser
sends `Origin` on a GET.

The extension should open the approval page with `tabs.create`. Firefox reports
that as a cross-site load (#6910), so for a request an extension made, the page
accepts a cross-site load that is a top-level document navigation. It refuses
every other cross-site load, such as a frame or a script's fetch, and refuses
all of them for a native request.

An upgrade whose `Origin` is an extension's is never accepted for its scheme
alone. It is accepted only when its single `freenet-grant.<token>` WebSocket
subprotocol names a grant bound to exactly that origin, on a loopback
connection with a loopback `Host`, no forwarding headers and a node that is
not hosted; the node then echoes the subprotocol. A token in the query string
or the `Authorization` header is refused on such an upgrade, a native grant
is never accepted from an extension origin, and an extension's grant is never
accepted without its origin. Every refusal is an HTTP 403 before the upgrade
(503 while the grant store cannot be read). Revocation closes an open
connection as for native grants.

The origin binding is a consent gate, not isolation between extensions: the
browser sets `Origin`, so web pages cannot forge it, but an extension allowed
to rewrite request headers could claim another extension's origin. It would
still need that extension's token, which only the approved extension received.
