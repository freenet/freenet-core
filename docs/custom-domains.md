# Custom domains

A node in hosted mode can serve a web app (a web-container contract) at a
domain its owner controls, such as `https://www.example.com/`, instead of at
`https://<public host>/v1/contract/web/<contract id>/`. The mapping comes from
DNS records the domain owner publishes. Any node can implement the same
convention, so a domain can be pointed at any server that supports it.

The implementation is `crates/core/src/server/custom_domains.rs`.

The DNS convention is also published as a standalone specification for
implementers: <https://freenet.org/build/manual/architecture/custom-domain-dns/>.

## The DNS convention

A domain owner publishes two things:

```text
www.example.com.            CNAME  web.freenet.org.
_freenet.www.example.com.   TXT    "contract=<contract instance id>"
```

`web.freenet.org` is the documented target for the public Freenet server.
`try.freenet.org` is also accepted: a domain may point at any of a server's
targets (see "Pointing at the server").

### The TXT record

- The record is named `_freenet.<hostname>` and has type TXT.
- The character-strings of each TXT record are joined with nothing between
  them (DNS splits a record longer than 255 bytes into several strings), then
  split on ASCII whitespace into `key=value` tokens.
- Keys are case-insensitive. Unknown keys are ignored, and so are records
  with no `contract=` token, so other TXT data can share the name.
- `contract=<id>` is the base58 contract instance id of the web-container
  contract. It must decode to exactly 32 bytes.
- All records together must name exactly one contract id. The same id in
  several records is fine. Two different ids make the mapping ambiguous, and
  it is not used.

### Pointing at the server

The hostname must resolve (A or AAAA, following CNAMEs) to at least one
address that one of the server's target hostnames also resolves to. A CNAME
to the target meets this, and so do an ALIAS, ANAME or flattened CNAME at a
zone apex, or A/AAAA records copied from the target. Customers never need to
know the server's addresses.

### Hostnames

- Lowercased. A trailing dot and a `:443` or `:80` port are removed.
- Letters, digits and hyphens only, in labels of 1 to 63 characters that do
  not start or end with a hyphen, with at least two labels.
- At most 244 characters, so `_freenet.<hostname>` is at most 253.
- Never an IP address, `localhost` or a name under `.localhost`, and never one
  of the server's own hostnames.

### Caching

- A verified mapping is cached for its DNS TTL (the smallest TTL of the TXT
  record, the hostname's addresses and the targets' addresses), clamped to
  between 30 seconds and 1 hour.
- A definite failure (no TXT record, an invalid or ambiguous one, no
  addresses, addresses that are not the server's) is cached for 60 seconds.
- A transient failure (timeout, SERVFAIL, a target that did not resolve) is
  cached for 15 seconds.
- When a verified mapping expires and refreshing it fails transiently, the old
  mapping is still served for up to 1 hour past its expiry, and the refresh is
  retried every 15 seconds. A definite failure ends it at once.

### What a custom domain serves

- `/` and every other path is the mapped contract: `/about` is served as
  `/v1/contract/web/<id>/about`. The browser's address bar shows the short
  path.
- `/v{1,2}/contract/web/<id>/...` is served only for the mapped contract. For
  any other contract it is a 404, except that a top-level document load
  (`Sec-Fetch-Dest: document`, such as a followed link) is redirected to the
  same path on the server's public origin. Iframes, fetches and subresources
  get the 404.
- These paths are passed through unchanged (reserved): `/v1/contract/command`
  and `/v2/contract/command` (the WebSocket API), `/permission/*`,
  `/v1/version`, `/v2/version`, `/v{1,2}/hosted/export`,
  `/v{1,2}/hosted/migrate/mint`, `/v{1,2}/hosted/migrate/pull` and
  `/freenet-notify-sw.js` (the notification service worker, which must be
  served from the origin that registers it).
- The hosted bar's "move my data to my own peer" link names the server's
  public origin (the first target) as its source, never the custom domain:
  the user's own peer pulls only from the hostnames on its migration allowlist
  (`ALLOWED_MIGRATION_HOSTS` in `client_api/hosted_migrate.rs`). The one-time
  token minted on the custom domain is pulled through the public origin.

Each custom domain is its own browser origin. Its owner can repoint DNS at
any time and then run their own code on that origin, so visitors trust the
domain owner, as on the ordinary web. The owner gains nothing on the public
host or on any other domain.

## Operator setup

### Node

Custom domains are off unless configured, and they require hosted mode. With
targets set and hosted mode off, the node logs an error and leaves the
feature off. In `config.toml` the keys are top-level (there is no table):

```toml
hosted-mode = true
allowed-host = ["try.freenet.org", "web.freenet.org"]
custom-domain-targets = ["web.freenet.org", "try.freenet.org"]
```

(CLI: `--custom-domain-target`, repeatable; env
`FREENET_CUSTOM_DOMAIN_TARGET`, which takes one value.) A domain must point at
one of the targets. No hostname is built into the node: every name comes from
this list.
The first target is the public origin, used for links to other apps and as
the CNAME target the verification page tells domain owners to use. Put the
name you document first: with the example above the page names
`web.freenet.org`, and cross-app links go there too. Each target should also be an
`allowed-host`; for the first one the node logs an error if it is not,
because the public host's own pages would be refused.

The verification page is at `https://<public host>/v1/hosted/domains`. It
checks a domain with a fresh lookup and explains any record that is missing
or wrong. A check does not change what the node serves: serving keeps its own
cached answer until that answer's TTL ends.

The names the node has approved certificates for are kept in
`custom-domain-certificates.txt` in the node's secrets directory, one per
line, so renewals after a restart are not counted as new. A name that has
served a request also has a `served <name>` line.

**Upgrading:** with custom domains on, a request that carries a forwarding
header (`X-Forwarded-*`, `Forwarded`, `X-Real-IP`) and whose Host is
`localhost` or an IP address gets 421. A reverse proxy that rewrites Host to
the node's address must stop doing so and pass the browser's Host through.

### Reverse proxy

The node expects a TLS front end on the same machine. For Caddy, with
`PORT` the node's ws-api port (7530 on the node behind try.freenet.org and
web.freenet.org):

```caddyfile
{
    on_demand_tls {
        ask http://127.0.0.1:PORT/v1/hosted/custom-domains/authorize
    }
}

# The node's own hosts keep their own site block and path allowlist. Add
# /v1/hosted/domains* to that allowlist, and make sure a client cannot pass
# the custom-site header through it:
try.freenet.org, web.freenet.org {
    reverse_proxy 127.0.0.1:PORT {
        header_up -X-Freenet-Custom-Domain-Site
        # The client's address, for the active-user cap's per-address limit
        # (see client-api-exposure.md). Overwrites any client-supplied value.
        header_up X-Freenet-Client-IP {client_ip}
    }
}

# Catch-all site for custom domains.
https:// {
    tls {
        on_demand
    }
    @wrong_host not expression {host} == {http.request.tls.server_name}
    respond @wrong_host 421
    reverse_proxy 127.0.0.1:PORT {
        header_up X-Freenet-Custom-Domain-Site 1
        header_up X-Freenet-Client-IP {client_ip}
    }
}
```

The Host and server-name comparison is case-sensitive. Browsers send both in
lowercase, so this only refuses a client that sends them in different
cases.

The node relies on three things here:

1. **Certificates are issued only for names the node approves.** The `ask`
   URL answers 200 only for a verified domain. The node answers it only to a
   loopback client, with an IP or `localhost` Host, no forwarding headers and
   no `X-Freenet-Custom-Domain-Site`, which is what Caddy's own `ask` request
   looks like. A name approved before and already serving is approved again
   unless DNS definitely says it is no longer set up; a busy or failing
   lookup does not block a renewal.
   Because wildcard DNS can make unlimited names verify, the node
   approves at most 30 new names an hour. That is the hard bound. Within it,
   at most 5 new names may be served by an ordinary wildcard record: the node
   asks for `_freenet.<random label>.<parent>`, where the parent is the name
   minus its first label, and a contract there means a wildcard. A custom
   authoritative DNS server can answer that probe differently and evade this
   check, so it is a filter for the common case, not a bound. Names with
   explicit records are also limited by Let's Encrypt's own limit of 50
   certificates per registered domain per week.

   So that one domain cannot use up what all domains share, the node also
   limits each registered domain (by the
   [public suffix list](https://publicsuffix.org/)): 5 new names an hour, 30
   `ask` lookups a minute for names not yet approved, and 2 `ask` lookups, 4
   serving lookups and 2 verification-page checks at a time. Until a name has
   served a request, its approvals are also limited each hour: 10 per name in
   all and, beyond each name's first, 30 per registered domain and 60 overall. A name that is
   serving is never refused by these limits.
2. **The catch-all site sets `X-Freenet-Custom-Domain-Site: 1`**, and no
   other site passes it through. A request carrying it is never treated as
   addressed to the node's own hosts.
3. **The catch-all site refuses a Host that is not the TLS server name**
   (421), so a certificate for one domain cannot carry requests for another.
   The node also relies on this to tell which names hold a certificate.

The node also answers 421 to any request that carries a forwarding header
(`X-Forwarded-*`, `Forwarded`, `X-Real-IP`) while its Host is `localhost` or an
IP address.

### The hosted bar on a custom domain

On a custom domain the hosted bar names the hostname, and its Account menu has
no "Restore from key" or "New ID". "Copy key" and "Export data" remain.
An operator's own hostnames listed in `identity-handoff-origins` (below) keep
the full menu.

### Moving users to a new hostname (identity handoff)

In hosted mode a visitor's identity is a random access key kept in the shell
page's `localStorage`. Browser storage is per origin, so a user of
`https://try.freenet.org` has no key on `https://web.freenet.org` and would
get a new, empty identity there. When both names are served by the same
node, the identity handoff copies the key across instead. No data moves: the
key is the same string, so the node finds the same per-user data.

`identity-handoff-source` names the origins that may already hold a key, and
`identity-handoff-origins` the ones that may receive it. It is off unless both keys are set, and it requires hosted mode:

```toml
identity-handoff-source = "https://web.freenet.org,https://try.freenet.org"
identity-handoff-origins = ["https://web.freenet.org", "https://river.freenet.org"]
```

(CLI: `--identity-handoff-source`, `--identity-handoff-origin` (repeatable);
env `FREENET_IDENTITY_HANDOFF_SOURCE`, `FREENET_IDENTITY_HANDOFF_ORIGIN`.
`FREENET_IDENTITY_HANDOFF_ORIGIN` takes one origin, like
`FREENET_CUSTOM_DOMAIN_TARGET`; list several with the repeated flag or the
config file.) Each origin is `https://` plus a hostname and an optional port,
with no path. An invalid one turns the feature off and is logged at `error!`.

`identity-handoff-source` takes one origin, or several separated by commas in
order of preference. An origin may be in both settings: it then receives from
the other sources and never asks itself. In the example, `river.freenet.org`
asks `web.freenet.org` and `try.freenet.org`, and `web.freenet.org` asks only
`try.freenet.org`. A visitor with a different key on each gets the one from
`web.freenet.org`, the first in the list. List every one of the node's own
hosts on which visitors get their first key: a visitor whose key is on one that
is left out gets a new, empty identity on the receiving origins. A custom domain
cannot be a source, because it never serves the handoff page, so a visitor who
starts on `river.freenet.org` still gets a separate identity on
`web.freenet.org`. Versions up to 0.2.181 accept only one source, and turn the
handoff off if they are given more.

How it works:

- On each source host, `GET /v1/hosted/handoff` serves a small page. Its
  `Content-Security-Policy: frame-ancestors` lists exactly the receiving
  origins other than that host, and it is served `no-store` with `Referrer-Policy: no-referrer`.
  On any other host, without hosted mode, or on a custom-domain request it
  is a 404.
- A shell page on a receiving origin that has no key yet loads that page from
  every source in hidden iframes and asks for the key. The page answers only its own
  parent, only when the parent's origin is on the list, and posts the
  answer to that exact origin. The shell accepts an answer only from the
  source origin and from the iframe it created for it, stores the key, and then
  starts as usual. A key from a later source is used only once every source
  before it has answered that it has none, or has run out of time. If no source
  has a key, the shell mints a fresh key as before. It gives up on a source
  whose iframe has not loaded after 5 seconds, or has loaded but not answered
  within 1 second. The sources are asked at the same time, so several take no
  longer than the slowest one. A 404 (for
  example because the proxy does not pass the path) and a failed load both
  count as loaded, since the browser shows an error page in the iframe.
- A key already stored on the receiving origin is never replaced, and a
  shell that has one does not load the handoff page at all. The handoff
  runs once per origin, whatever its outcome, so "New ID" on the new origin
  gives a fresh identity rather than fetching the old one back. This also
  means that if the one attempt fails or is too slow, the browser gets a
  fresh identity on the new origin. In that case, and when a user already
  had a key on the new origin, the old identity can still be recovered with
  "Copy key" on the old origin and "Restore" in the Account menu on the new
  one, for as long as the old origin still shows its pages (see "Redirecting
  the old hostname" below).

**Only list origins you control.** The key unlocks every app's data for that
user. Never list a custom domain owned by someone else, and never derive the
list from custom-domain verification: whoever controls a domain's DNS can
point it elsewhere and run their own code on that origin at any time. A
first-party domain you own, such as `river.freenet.org`, is fine.

The receiving origins must be the same site as the sources (for example all
under `freenet.org`). Each iframe then reads its source origin's own storage
in Chromium, Firefox and WebKit. A receiving origin on another site would see
partitioned, empty storage and mint a fresh key.

Each source host's reverse proxy must pass `/v1/hosted/handoff` through: add
it to the public host's path allowlist next to `/v1/hosted/domains*`. Nothing
changes for the receiving origins.

Deploy in this order, because a receiver that cannot reach the source page
gives each new visitor a fresh identity, once, with no retry:

1. Add `/v1/hosted/handoff` to each source host's proxy allowlist.
2. Configure the node with `identity-handoff-source` and
   `identity-handoff-origins`, restart it, and check that the page of each
   source is served through the proxy:
   `curl -sI https://web.freenet.org/v1/hosted/handoff` and
   `curl -sI https://try.freenet.org/v1/hosted/handoff` must each answer `200`
   with a `Content-Security-Policy` header ending in
   `frame-ancestors <receiving origins other than that source>`. A redirect is
   a failure too: a host whose pages redirect elsewhere must still answer this
   path itself.
3. Only then send users to the receiving origins.

Step 2 turns on the receiving side too, for anyone already visiting a
receiving origin, which is why the proxy change comes first. If the `curl`
check fails, remove the two settings again until the proxy is fixed.

#### Redirecting the old hostname

Once the handoff works, the source host can send page visits to the new
hostname. Redirect only top-level page loads. The handoff page must keep
answering on the source host, because the new hostname reads the old key
through it, and tabs already open there still need their WebSockets, assets,
`/permission/*`, `/v1/hosted/*` and app iframes (`__sandbox`). For Caddy, inside
the site block that serves both names:

```caddyfile
@old_name_page {
    host try.freenet.org
    method GET
    path / /v1/contract/web/* /v2/contract/web/*
    not path /v1/contract/web/*/assets/* /v2/contract/web/*/assets/*
    not vars_regexp {http.request.uri.query} (^|&)__sandbox
    expression `header({'Sec-Fetch-Dest': 'document'}) || (!header({'Sec-Fetch-Dest': '*'}) && path_regexp('^/(v[12]/contract/web/[^/]+/)?$'))`
}
header @old_name_page Cache-Control no-store
redir @old_name_page https://web.freenet.org{uri} 302
```

Browsers mark a page load with `Sec-Fetch-Dest: document`. For a client that
sends no such header, only `/` and an app's root page are redirected. A `302`
with `no-store` is not remembered by browsers, so it can be undone. If the
site block refuses some paths before proxying, repeat those conditions in the
matcher, since `redir` runs before `handle` and `reverse_proxy`.

Check both halves afterwards. Use GET, because the rule ignores the HEAD
request that `curl -I` sends:

- `curl -s -o /dev/null -D - https://try.freenet.org/` must answer `302` with
  a `Location` on the new hostname.
- `curl -s -o /dev/null -D - https://try.freenet.org/v1/hosted/handoff` must
  still answer `200`.

Effects to expect:

- The Account menu on the old hostname can no longer be reached by an ordinary
  visit, so neither can "Copy key" there. A user whose one handoff attempt
  failed, or who already had a different key on the new hostname, can then no
  longer recover the old identity on their own. The old key stays in the
  browser's storage for the old origin, so lifting the redirect makes "Copy
  key" available again.
- Reloading a tab still open on the old hostname moves it to the new one. That
  includes the reload after "Restore from key" or "New ID": if the new
  hostname already has a key, that key is used instead.

### Limits

These are known and accepted:

- Limits shared by all domains can still be exhausted, which delays new
  domains. Names that are already serving keep renewing.
- The approved-names file holds at most 50,000 names and never forgets one.
  Past that, a new name is approved but not remembered at all: every later
  ask for it counts as new again, against the hourly limit, and it gets none
  of the renewal exemptions.
- A name approved before can still make the node do serving lookups for it.
  Those are bounded by the 32 concurrent serving lookups and by the 15 s cache
  of a failed lookup.

Run several front ends only with shared certificate storage: an ACME
challenge answered by a different server than the one that asked fails.
