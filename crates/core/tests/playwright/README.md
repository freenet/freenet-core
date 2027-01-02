# Shell Playwright smoke tests

Browser smoke tests for the Freenet gateway **shell + sandboxed iframe
postMessage contract** (freenet/freenet-core#3856).

These exercise, in real headless Chromium, Firefox and WebKit, the JavaScript
the node injects into the shell page and the sandboxed iframe — `SHELL_BRIDGE_JS`,
`WEBSOCKET_SHIM_JS`, `NAVIGATION_INTERCEPTOR_JS` in
`crates/core/src/server/path_handlers.rs` — and the CSP headers it serves
(`SHELL_PAGE_CSP`, `sandbox_csp_for_origin` in
`crates/core/src/server/client_api.rs`). Before this suite, that code was only
guarded by Rust-level substring assertions on the emitted JS; four regressions
(#3842, #3849, #3852, #3854) shipped to production through that gap.

## How it runs

The Rust harness `crates/core/tests/playwright_shell.rs` owns the node
lifecycle. It:

1. boots a single in-process gateway node via `#[freenet_test]`,
2. publishes `fixture-webapp/` as a Freenet **website contract** using the real
   `fdev website publish` path (with an isolated `XDG_CONFIG_HOME` so it never
   touches your `~/.config/freenet`),
3. waits until the shell route serves over HTTP, then
4. runs this Playwright project with the shell URL in `FREENET_SHELL_URL`.

Specs tagged `@hosted` (in `tests/permission-user-token.spec.ts` and
`tests/moved-app.spec.ts`) need a hosted node behind TLS, so they run in a
second harness test, `hosted_shell_permission_token_via_playwright`. It
publishes the fixture on a standalone node that is not hosted, restarts the
same data directory in hosted mode, puts `hosted-tls-proxy.mjs` in front of it
(https with the test certificate in `crates/core/tests/data/tls_native_roots/`,
adding `X-Forwarded-Proto: https` as a same-host TLS proxy does), and runs `npx
playwright test --grep @hosted`. The first harness test runs every spec that
has no special-pass tag. `@ipv6-loopback` specs run in
`ipv6_loopback_shell_via_playwright`, against a node on `[::1]`. Without
`FREENET_PLAYWRIGHT=1` the hosted test returns before booting any node.

The Playwright step is opt-in: the harness only launches the browser when
`FREENET_PLAYWRIGHT=1`. A plain `cargo test`/`cargo nextest` run publishes the
fixture, confirms the shell serves, and returns early — so a checkout without
Node/browsers never fails. The dedicated `.github/workflows/playwright-shell.yml`
job installs the browsers and sets the flag.

### Fixture WASM

The fixture is published with the **prebuilt** website-container WASM embedded
in `fdev` (`crates/fdev/resources/web_container.wasm`). That keeps the test
free of a `wasm32-unknown-unknown` build step and makes the contract key
deterministic per fdev version. See `contracts/web-container/README.md` for the
(rare) procedure to rebuild that committed binary.

## Running locally

```bash
# one-time, from this directory:
npm ci
npx playwright install --with-deps chromium firefox webkit

# from the workspace root:
cargo build --bin fdev
FREENET_PLAYWRIGHT=1 cargo nextest run -p freenet \
  --features testing --test playwright_shell --no-capture
```

To iterate on the specs alone against an already-running node, point
`FREENET_SHELL_URL` at its shell route and run `npx playwright test` directly.

> Linux-only: the harness binds the node to a varied `127.x.y.1` loopback for
> test isolation. The full `127.0.0.0/8` range is loopback on Linux but not on
> macOS, where only `127.0.0.1` is reachable by default.

## Specs that open the node's home page

Import `test` from `./fixtures`, not from `@playwright/test`. The home page asks
`api.github.com` for the latest release, and GitHub allows 60 such calls an hour
per address. `playwright.config.ts` stores an answer in every new browser
profile, so the page does not ask, and the `test` from `fixtures.ts` fails a test
whose page asks anyway.

A test that turns JavaScript off must also set
`storageState: { cookies: [], origins: [] }`: Firefox otherwise hangs while
storing that answer (see `connecting-recovery.spec.ts`).

## Why the fixture's external link targets `example.com`, not localhost

The shell's `open_url` bridge deliberately **refuses** to open `localhost`,
`127.0.0.1`, `::1`, and `0.0.0.0` URLs — it must not be usable as a proxy from
a sandboxed contract to other services on the operator's machine
(`path_handlers.rs` `open_url` handler). So the cross-origin fixture link uses
`https://example.com/external` (RFC 2606 documentation domain), which clears
that blocklist and is intercepted *before* any network request is made — the
test never actually reaches example.com. A side effect of the same blocklist:
you cannot use the Freenet shell to open links to your own local dev servers
(e.g. `http://localhost:3000`); that is an accepted security trade-off, not a
bug.
