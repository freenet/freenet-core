---
paths:
  # Match the CI filter that triggers this rule's own test suite:
  # playwright-shell.yml fires on crates/core/src/server/**, so anything
  # narrower leaves files that run the Playwright job without loading the rule
  # that explains it (34 such files when this was scoped to path_handlers +
  # client_api alone, including every *.test.mjs and home_page/assets/).
  - "crates/core/src/server/**"
  - "crates/core/tests/playwright/**"
  - "crates/core/tests/playwright_shell.rs"
  - ".github/workflows/playwright-shell.yml"
---

# Browser Assets (JS the node injects into pages)

Applies to `crates/core/src/server/path_handlers/assets/` — `shell_bridge.js`,
`navigation_interceptor.js`, `websocket_shim.js`, and anything else served into
a real browser — plus the HTML/CSP the node wraps around them
(`path_handlers.rs`, `client_api.rs`).

## Why this directory has its own rules

These files are `include_str!`-embedded into the node binary, so a node upgrade
changes the JS running in **every** locally-served web app at once — River,
Delta, Atlas and any third-party app — with no contract republish and no WASM
re-key. That is a nice property for shipping fixes and a dangerous one for
shipping bugs: the blast radius of a mistake here is every app on every
upgraded node simultaneously.

The recurring failure mode is that **the whole Rust test suite plus the
`riverctl` smoke tests can be green while every app in a browser is broken**.
Rust tests assert substrings of the emitted JS; they do not execute it, they
have no DOM, no sandboxed iframe, no CSP, no per-origin connection budget, and
no per-engine behaviour. `riverctl` is not a browser at all — it speaks the
contract API directly and never loads the shell.

Two production incidents, both green in CI:

- **#4945** (0.2.107) — reading `navigator.serviceWorker` throws a
  `SecurityError` in a sandboxed document without `allow-same-origin`. The
  property exists, so `'serviceWorker' in navigator` passed; the getter threw.
  An uncaught throw killed `freenetBridge()` before its message handlers
  installed, and every locally-served web app hung at loading. Only reproducible
  inside a genuinely sandboxed iframe.
- **#5213** — the shell subscribed to permission prompts with an `EventSource`,
  a normal HTTP request held open for the tab's whole life. Every Freenet app
  shares the node's single origin and browsers cap HTTP/1.1 at ~6 connections
  per origin, so six open tabs consumed the budget permanently and a seventh
  tab's document request queued forever with no error. Only reproducible with
  real tabs against a real connection scheduler.

The generalisable shape: **a browser-only resource budget or a browser-only
security boundary is invisible to every non-browser test.** Connections per
origin, sandbox/opaque-origin restrictions, CSP, popup blocking, storage
partitioning, and bfcache all behave differently — or only exist — in a real
engine.

## Rules

### 1. A behavioural change here needs a Playwright test, not only a Rust assertion

The suite lives in `crates/core/tests/playwright/`, is driven by
`crates/core/tests/playwright_shell.rs` (which boots a node via
`#[freenet_test]`, publishes a fixture webapp, and exports `FREENET_SHELL_URL`),
and runs in `.github/workflows/playwright-shell.yml`, on PRs only, path-filtered
to `crates/core/src/server/**` and the few other paths listed there.

Know its limit: that workflow is **not a required check**, so the strongest
guard for these invariants cannot block a merge while the weaker substring pins
can. Tracked in #5275. Until that is fixed, treat a red or unfinished
Playwright run as blocking by hand even though CI will not enforce it: the suite
does not run again on main after the merge.

Keep the Rust substring assertions — they are a fast local signal — but do not
mistake them for the guard. State their scope in a comment where they live.

### 2. Pin the invariant, not the spelling of one violation

`!html.contains("EventSource(")` rules out exactly the construct that
shipped. A streamed `fetch()` or a long-poll breaks the same invariant and
passes. Where a real invariant exists ("the shell holds no HTTP request open"),
assert it behaviourally: see
`crates/core/tests/playwright/tests/connection-exhaustion.spec.ts`, which loads
the shell, waits, and fails if any request is still unfinished.

### 3. Test in all three engines, and make sure the assertion can fail there

`playwright.config.ts` runs chromium, firefox and webkit deliberately. Per-engine
divergence is the norm in this directory: #5087 (blank new tab) reproduces only
in WebKit, #5106 (dead click) only in Firefox, and the #3818 sandbox-escape
guard passes **vacuously** in Chromium, where the escape dies a step earlier and
the assertion runs against an empty set. A chromium-only matrix is how #5087
shipped green. Do not narrow the matrix.

### 4. Reproduce in the real context, not a convenient one

A top-level `eval` is not a sandboxed iframe (#4945 needed an opaque origin);
separate `BrowserContext`s do not share a connection pool (#5213 needed one
context); and a feature-detect that reads a property is not the same as one that
survives a throwing getter. If the test does not run where the bug lives, it
cannot fail. Ask what input would make the new assertion red, and confirm it.

### 5. Assume every open tab pays the cost

Anything the shell holds — a connection, a timer, a listener, an observer — is
held once per open tab, and users routinely keep several Freenet apps open
against one origin. Before adding a persistent resource, multiply it by ten
tabs and check the browser-imposed ceiling.

### 6. Contract HTML is served `no-store`, by route, not by handler

A contract's bundle changes at a stable URL on every republish, so a cached
HTML document under `/v{1,2}/contract/web/<key>/` pins an open tab to the old
build (#5323). The guarantee is the `no_store_html(...)` wrapper in
`client_api/v1.rs` and `v2.rs`, keyed on the HTML `Content-Type`, not any
handler. A new route that serves contract HTML (or a new API version module)
must be registered inside it. Nothing will fail if it is not, because
`contract_html_is_served_no_store_and_assets_are_not` only exercises the
routes it lists.

Assets are deliberately NOT `no-store`: the reverse proxy in front of
web.freenet.org, formerly try.freenet.org (its `@assets` matcher) adds
`Cache-Control: public, max-age=31536000, immutable` to files directly under
`assets/` and passes the node's header through alongside, so a `no-store` from
the node would cancel that in the browser. Unhashed assets therefore stay
heuristically cacheable through `ServeFile`'s `Last-Modified`; the fix for
those is conditional requests plus `no-cache` (#5888), not `no-store`. The
match is by `Content-Type` (`text/html`, `application/xhtml+xml`), so an SVG
loaded as a document is not covered.

### 7. On a custom domain the address bar is not the contract key

On a custom domain (`server/custom_domains.rs`, `docs/custom-domains.md`) the
shell runs in clean-URL mode: the node passes `{"cleanUrls":true,
"publicOrigin":...}` as `freenetBridge`'s fourth argument, `CLEAN_URLS` is
true, and the address bar shows `/about` rather than
`/v1/contract/web/<id>/about`. So `location.pathname` there does NOT contain
the contract prefix, and anything keyed on the contract must take the prefix
from the iframe's `data-src` instead. Use the helpers between the
`clean-urls:BEGIN/END` markers in `shell_bridge.js`: `consentKeyFor`
(per-contract storage keys), `addressBarPath` (what `pushState` writes; it
never produces a `//` or `/\` path) and `crossContractTarget` (a hop to
another contract goes to the public origin, because a custom domain serves
only its own contract). `/` is the app there, not the dashboard, so a node page
must not use it as a way out (`errors/assets/connecting.html` looped on it).
The helpers are unit-tested by
`shell_bridge_clean_urls.test.mjs` and exercised in all three engines by
`tests/playwright/tests/custom-domain.spec.ts`. Outside clean-URL mode every
helper returns what the shell produced before.

The notification worker (`notify_sw.js`) sees only tab URLs, and a URL with no
prefix is the app on a custom domain but the dashboard on a node's own origin.
So the shell tells it which with `fnCleanUrls` in the notification data; never
infer it from the URL.

### 8. Geolocation goes through the shell, never through `allow=`

The app frame's opaque origin makes every engine refuse geolocation, whatever
the iframe's `allow=` says (#5254), so do not "fix" it by adding `geolocation`
there. `geolocation_shim.js` (injected into each app page) forwards
`navigator.geolocation` and `navigator.permissions.query({name:'geolocation'})`
to the shell, and `makeGeoBroker` (between the `geo-broker:BEGIN/END` markers
in `shell_bridge.js`) asks the user per app and calls the real API. Keep the
broker free of globals: everything comes in through `deps`, which is what lets
`shell_bridge_geolocation.test.mjs` run it in Node.

Consent lives in the node origin's localStorage: `freenet_geo:<contract>` is
`granted` for "Always", and `freenet_geo_deny:<contract>` holds the time of a
Deny (kept 24 h). `/permission/apps` (`apps_permissions.html`) reads and
removes both prefixes directly, so a rename in one file silently breaks
revocation in the other. Hosted nodes and custom domains never offer or read
"Always", and keep a Deny for one hour instead of 24: they have no reachable
page to revoke or clear either from.

An answer given in a tab ("Allow while this tab is open" or Deny) comes before
one stored by another tab, but a Deny being cleared (on `/permission/apps`, or
by an Allow elsewhere) lets an open tab ask again, and revoking an Always ends
"Allow while this tab is open" too. A bar removed unanswered (the app cleared
the request, or the page went away, whether the app or the user navigated)
counts as withdrawn: three that were up at least 600 ms (the length of the
arming wait), or eight of any length, and that page gets POSITION_UNAVAILABLE
without a bar (not a Deny, nothing stored) until a reload, another tab's
Always or cleared Deny, or ten minutes after the last withdrawal. Counts below
the limit are forgotten after the same ten minutes.

The bar's click guards: the wait starts two animation frames after it is added
and every press is judged by its input timestamp; it re-arms on shell overlays
(added, removed, shown or hidden), visibility, window or viewport resize,
focus returning to the window (polled, since focus is usually in the app
frame), focus arriving on a button (any focus: a mouse press never gives
it), fullscreen changes, early presses and repeating keys; no click counts
while fullscreen; a
mouse press needs pointer movement inside the bar since it last armed, at least
250 ms before the press; a keyboard click needs its keydown after arming; a
click with no key or pointer (assistive technology) needs only the arming; a
mouse press never moves focus into the bar (`mousedown` is cancelled), so a
refused click cannot leave a focused button for a later Space or Enter. A
refused click says why in `[data-geo-hint]`, drawn above the bar so the buttons
never move. All are browser-tested and mutation-checked. Do not add a shell
widget that is `position: fixed` and animates by style or class while the bar
is up: each change re-arms it. Known residuals: touch and pen are not held to
the movement rule, so a popup or picker that closes under a finger or a
hovering pen is not caught; an activation that focuses a button and clicks
it at once (an access key, possibly some assistive technology) is refused
the first time, since the focus re-arms the bar. Add a guard only for a gap
that grants consent outright (the focus re-arm and the mouse focus rule each
closed one); any other gap in the click timing is recorded here as a
residual.

The app's title is shown as its claim in its own span, unquoted, on one line
clipped across (not up and down, so marks are drawn), with letters, marks,
digits, plain punctuation and ZWNJ/ZWJ kept; runs of marks and joiners
together are cut to two; Hangul fillers and joiners at either end are
dropped; a title with no letter or digit left shows no claim. Lookalikes
(Cyrillic letters, mathematical alphanumerics) are shown: the claim is
labelled as the app's, and the contract key before it is the identity.
The withdrawal count's ten minutes are measured either way, so a clock
stepped back that far also forgets it.

The shell's "granted" is its own per-app consent; the browser may still show
its own prompt for the node origin, and `permissions.query` returns a snapshot
that never fires `change`. On a plain http origin (not a secure context) the
shell answers POSITION_UNAVAILABLE without asking. A `<head>` script that calls
geolocation while the page loads runs before the shim and gets the browser's
refusal. The shim exchanges messages only with a parent on its own origin.
Browser coverage is `tests/playwright/tests/geolocation.spec.ts`, which needs
the second fixture contract (`FREENET_SHELL_URL_B`) for the per-app test.

### 9. The dashboard refresh replaces `<main>` every 5 seconds

`fetchAndSwapDashboard` in `home_page/assets/dashboard.js` puts back what the
reader would lose: open sections (by `id`), sort order, filter text and caret,
sideways table scroll and focus. Focus is put back by `focusKey`, which recognises an element by its
tag, nearest named container and the value it acts on. If you add a repeated
control that acts on a value (one button per row, say), put that value in one
of the attributes `focusKey` lists, or focus will follow the position and not
the row. The swap is skipped while text in `<main>` is selected. Dialogs live
outside `<main>` and close through `hideDialog`. Browser coverage is
`tests/playwright/tests/dashboard-keyboard.spec.ts`.

### 10. Load the app's frame with `navigateFrame`, and keep `navigate` and `hash`

Setting `iframe.src`, even for the first load, sometimes adds a history entry in
Chromium and WebKit when Back or Forward reloads the shell. An app whose
contract id changes leaves a page at its old address that nobody can ever
update (#6568). It forwards with the `navigate` and `hash` messages, so an
incompatible change to either breaks old links for good. Browser coverage is
`tests/playwright/tests/moved-app.spec.ts`.
