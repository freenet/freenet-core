import { test, expect, type Page } from "@playwright/test";

// Clean-URL mode on a custom domain, in a real browser
// (crates/core/src/server/custom_domains.rs; `CLEAN_URLS` and the
// `clean-urls:BEGIN/END` helpers in path_handlers/assets/shell_bridge.js).
//
// Run only by `custom_domain_clean_urls_via_playwright` in
// crates/core/tests/playwright_shell.rs, which starts a hosted node with
// custom-domain-targets = ["try.example.test"], installs a test-only static
// DNS mapping app.example.test to the fixture contract, and puts
// hosted-tls-proxy.mjs in front of it. The browser reaches both names through
// that proxy's CONNECT tunnel (FREENET_HTTP_PROXY), so the URLs carry no
// port, exactly as behind a front end on 443.
//
// Tagged @custom-domain: the other passes exclude it.

const proxy = process.env.FREENET_HTTP_PROXY;
const APP = "https://app.example.test";
const PUBLIC = "https://try.example.test";
// Any well-formed contract id other than the fixture's.
const OTHER = "11111111111111111111111111111112";
// The fixture contract's key, for its page on the public origin.
const KEY = process.env.FREENET_CONTRACT_KEY;

test.use({
  proxy: proxy ? { server: proxy } : undefined,
  ignoreHTTPSErrors: true,
});

// The `@custom-domain` pass is only ever selected by that harness, which
// always sets FREENET_HTTP_PROXY. Fail rather than skip without it, so the
// pass can never go green having run nothing. (Not at module level: every
// pass loads this file, and the others exclude these tests by tag.)
test.beforeEach(() => {
  if (!proxy) {
    throw new Error(
      "custom-domain.spec.ts needs FREENET_HTTP_PROXY from " +
        "custom_domain_clean_urls_via_playwright (playwright_shell.rs)",
    );
  }
});

async function fixtureFrame(page: Page) {
  await expect(page.locator("iframe#app")).toBeAttached();
  const frame = page.frameLocator("iframe#app");
  await expect(frame.locator("#title")).toBeVisible();
  return frame;
}

test("@custom-domain the root of a custom domain is the app, at a clean URL", async ({
  page,
}) => {
  await page.goto(`${APP}/`);
  await fixtureFrame(page);
  await expect(page).toHaveURL(`${APP}/`);
});

test("@custom-domain an in-app link shows the clean path; reload and back/forward keep working", async ({
  page,
}) => {
  await page.goto(`${APP}/`);
  const frame = await fixtureFrame(page);

  await frame.locator("#same-origin-link").click();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  // The address bar shows the clean path, never the contract prefix.
  await expect(page).toHaveURL(`${APP}/page2.html`);

  // A reload of the deep link serves the same page.
  await page.reload();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html`);

  // Back from a fresh document load is an ordinary history step.
  await page.goto(`${APP}/`);
  await fixtureFrame(page);
  await page.goBack();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html`);
  await page.goForward();
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  await expect(page).toHaveURL(`${APP}/`);

  // Back across an in-place hop restores the previous page in the iframe,
  // and the address bar never shows the prefix.
  await page.frameLocator("iframe#app").locator("#same-origin-link").click();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html`);
  // Back across an in-place hop is a popstate that swaps the iframe; the
  // address bar must follow it (#6550), since on a custom domain it is the
  // site's visible URL.
  await page.goBack();
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  await expect(page).toHaveURL(`${APP}/`);
  await page.goForward();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html`);
  await page.goBack();
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  await expect(page).toHaveURL(`${APP}/`);
});

test("@custom-domain an in-app link with a query keeps it in the clean URL", async ({
  page,
}) => {
  await page.goto(`${APP}/`);
  const frame = await fixtureFrame(page);
  await frame.locator("body").evaluate((body) => {
    const a = document.createElement("a");
    a.id = "query-link";
    a.href = "/page2.html?room=abc&__sandbox=1&_freload=1#sec";
    a.textContent = "page 2 with a query";
    body.appendChild(a);
  });
  await frame.locator("#query-link").click();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html?room=abc#sec`);
  // Back and Forward across the hop: the popstate restore compares the frame
  // URL with history.state.iframePath, query included.
  await page.goBack();
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  await expect(page).toHaveURL(`${APP}/`);
  await page.goForward();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html?room=abc#sec`);
  await page.reload();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html?room=abc#sec`);
});

test("@custom-domain Back and Forward across two in-place hops keep the clean URL on the page shown", async ({
  page,
}) => {
  await page.goto(`${APP}/`);
  const frame = await fixtureFrame(page);
  await frame.locator("#same-origin-link").click();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html`);
  await page
    .frameLocator("iframe#app")
    .locator("body")
    .evaluate((body) => {
      const l = document.createElement("a");
      l.id = "to-c";
      l.href = "no-title.html";
      l.textContent = "page 3";
      body.appendChild(l);
    });
  await page.frameLocator("iframe#app").locator("#to-c").click();
  await expect(
    page.frameLocator("iframe#app").locator("#no-title-page"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/no-title.html`);

  await page.goBack();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html`);
  await page.goBack();
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  await expect(page).toHaveURL(`${APP}/`);
  await page.goForward();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html`);
});

test("@custom-domain a root-relative in-app link is a page of the app", async ({
  page,
}) => {
  await page.goto(`${APP}/`);
  const frame = await fixtureFrame(page);
  await frame.locator("#root-relative-link").click();
  // An in-place hop: the iframe shows page 2 and the address bar shows the
  // clean path, with no full reload to the public origin.
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await expect(page).toHaveURL(`${APP}/page2.html`);
  await expect(page).not.toHaveURL(/\/contract\/web\//);
});

test("@custom-domain a link to another contract goes to the public origin", async ({
  page,
}) => {
  await page.goto(`${APP}/`);
  const frame = await fixtureFrame(page);
  // A same-origin link into another contract's space, as an app would have.
  await frame.locator("body").evaluate((body, other) => {
    const a = document.createElement("a");
    a.id = "cross-contract-link";
    a.href = `/v1/contract/web/${other}/page?x=1`;
    a.textContent = "other app";
    body.appendChild(a);
  }, OTHER);
  await frame.locator("#cross-contract-link").click();
  await page.waitForURL(`${PUBLIC}/v1/contract/web/${OTHER}/page?x=1`, {
    waitUntil: "commit",
  });
});

test("@custom-domain opening another contract's URL on a custom domain redirects to the public origin", async ({
  page,
}) => {
  await page.goto(`${APP}/v1/contract/web/${OTHER}/`, { waitUntil: "commit" });
  await page.waitForURL(`${PUBLIC}/v1/contract/web/${OTHER}/`, {
    waitUntil: "commit",
  });
});

// "Move to my peer" in the hosted bar (#6588). The user's own peer accepts only
// the node's public hostnames as a migration source, so on a custom domain the
// link must name the public origin, not the domain owner's name. Only the
// bar's own output is read: window.open is stubbed so nothing navigates to the
// local peer.
async function migrateLinkFrom(page: Page): Promise<URL> {
  await page.evaluate(() => {
    window.open = () => null;
  });
  await page.locator("#fnacctbtn").click();
  await page.locator("#fnmigrate").click();
  const link = page.locator("#fnmigratelink");
  await expect(link).not.toHaveValue("");
  return new URL(await link.inputValue());
}

test("@custom-domain the migrate link names the public origin, and its token pulls through it", async ({
  page,
}) => {
  await page.goto(`${APP}/`);
  await fixtureFrame(page);
  const url = await migrateLinkFrom(page);
  expect(url.origin + url.pathname).toBe("http://127.0.0.1:7509/hosted/import");
  expect(url.searchParams.get("source")).toBe(PUBLIC);

  // A token minted on the custom domain pulls through the public origin.
  const pt = url.searchParams.get("pt");
  expect(pt).toBeTruthy();
  const pull = await page.request.get(
    `${PUBLIC}/v1/hosted/migrate/pull?pt=${encodeURIComponent(pt!)}`,
  );
  expect(pull.status()).toBe(200);
  expect((await pull.body()).length).toBeGreaterThan(0);
});

test("@custom-domain the migrate link on the public origin still names the page's own origin", async ({
  page,
}) => {
  // Fail, rather than load a page for the key "undefined", if the harness did
  // not pass the fixture's key.
  expect(KEY, "FREENET_CONTRACT_KEY from playwright_shell.rs").toBeTruthy();
  await page.goto(`${PUBLIC}/v1/contract/web/${KEY}/`);
  await fixtureFrame(page);
  const url = await migrateLinkFrom(page);
  expect(url.searchParams.get("source")).toBe(PUBLIC);
});

test("@custom-domain the bar names the host and cannot replace the access key", async ({
  page,
}) => {
  await page.goto(`${APP}/`);
  const bar = page.locator("#fnbar");
  await expect(bar.locator(".fnhost")).toHaveText(
    "You are on app.example.test.",
  );
  // The wrapped bar still leaves the app its room.
  await expect(page.locator("iframe#app")).toBeInViewport();
  await page.locator("#fnacctbtn").click();
  await expect(page.locator("#fncopy")).toBeVisible();
  await expect(page.locator("#fnrestore")).toHaveCount(0);
  await expect(page.locator("#fnnewid")).toHaveCount(0);
});

test("@custom-domain the node's own host keeps the access key controls", async ({
  page,
}) => {
  await page.goto(`${PUBLIC}/v1/contract/web/${KEY}/`);
  await page.locator("#fnacctbtn").click();
  await expect(page.locator("#fnrestore")).toBeVisible();
  await expect(page.locator("#fnnewid")).toBeVisible();
  await expect(page.locator("#fnbar .fnhost")).toHaveCount(0);
});
