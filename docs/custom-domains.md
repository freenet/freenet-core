# Custom domains

A node in hosted mode can serve a web app (a web-container contract) at a
domain its owner controls, such as `https://www.example.com/`, instead of at
`https://<public host>/v1/contract/web/<contract id>/`. The mapping comes from
DNS records the domain owner publishes. Any node can implement the same
convention, so a domain can be pointed at any server that supports it.

The implementation is `crates/core/src/server/custom_domains.rs`.

## The DNS convention

A domain owner publishes two things:

```text
www.example.com.            CNAME  try.freenet.org.
_freenet.www.example.com.   TXT    "contract=<contract instance id>"
```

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
  any other contract it is a 404, except that a top-level navigation (a
  followed link) is redirected to the same path on the server's public origin.
- These paths are passed through unchanged (reserved): `/v1/contract/command`
  and `/v2/contract/command` (the WebSocket API), `/permission/*`,
  `/v1/version`, `/v2/version`, `/v{1,2}/hosted/export`,
  `/v{1,2}/hosted/migrate/mint`, `/v{1,2}/hosted/migrate/pull` and
  `/freenet-notify-sw.js` (the notification service worker, which must be
  served from the origin that registers it).

Each custom domain is its own browser origin. Its owner can repoint DNS at
any time and then run their own code on that origin, so visitors trust the
domain owner, as on the ordinary web. The owner gains nothing on the public
host or on any other domain.

## Operator setup

### Node

Custom domains are off unless configured, and they require hosted mode. With
targets set and hosted mode off, the node logs an error and leaves the
feature off.

```toml
[ws-api]
hosted-mode = true
allowed-host = ["try.freenet.org"]
custom-domain-targets = ["try.freenet.org"]
```

(CLI: `--custom-domain-target`, repeatable; env
`FREENET_CUSTOM_DOMAIN_TARGET`.) A domain must point at one of the targets.
The first target is the public origin, used for links to other apps and in
the verification page. It should also be an `allowed-host`, or the node logs
an error, because the public host's own pages would be refused.

The verification page is at `https://<public host>/v1/hosted/domains`. It
checks a domain and explains any record that is missing or wrong.

### Reverse proxy

The node expects a TLS front end on the same machine. For Caddy:

```caddyfile
{
    on_demand_tls {
        ask http://127.0.0.1:7509/v1/hosted/custom-domains/authorize
    }
}

# The public host keeps its own site block and path allowlist. Add
# /v1/hosted/domains* to that allowlist.

# Catch-all site for custom domains.
https:// {
    tls {
        on_demand
    }
    @wrong_host not expression {host} == {http.request.tls.server_name}
    respond @wrong_host 421
    reverse_proxy 127.0.0.1:7509 {
        header_up X-Freenet-Custom-Domain-Site 1
    }
}
```

The node relies on three things here:

1. **Certificates are issued only for names the node approves.** The `ask`
   URL answers 200 only for a verified domain. The node answers it only to a
   loopback client, with an IP or `localhost` Host and no forwarding headers,
   which is what Caddy's own `ask` request looks like. Because wildcard DNS can
   make unlimited names verify, the node approves at most 10 names it has
   never approved before per parent domain (the name minus its first label)
   and 60 in total per hour.
2. **The catch-all site sets `X-Freenet-Custom-Domain-Site: 1`**, and no
   other site sets it. A request carrying it is never treated as addressed to
   the node's own hosts.
3. **The catch-all site refuses a Host that is not the TLS server name**
   (421), so a certificate for one domain cannot carry requests for another.

The node also answers 421 to any request that carries a forwarding header
(`X-Forwarded-*`, `Forwarded`, `X-Real-IP`) while its Host is `localhost` or an
IP address.

Run several front ends only with shared certificate storage: an ACME
challenge answered by a different server than the one that asked fails.
