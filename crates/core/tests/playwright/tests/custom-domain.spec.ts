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

test.use({
  proxy: proxy ? { server: proxy } : undefined,
  ignoreHTTPSErrors: true,
});

test.beforeEach(() => {
  test.skip(!proxy, "needs the custom-domain harness (FREENET_HTTP_PROXY)");
});

async function fixtureFrame(page: Page) {
  await expect(page.locator("iframe#app")).toBeAttached();
  const frame = page.frameLocator("iframe#app");
  await expect(frame.locator("#title")).toBeVisible();
  return frame;
}

function pathOf(page: Page): string {
  return new URL(page.url()).pathname;
}

test("@custom-domain the root of a custom domain is the app, at a clean URL", async ({
  page,
}) => {
  await page.goto(`${APP}/`);
  await fixtureFrame(page);
  expect(page.url()).toBe(`${APP}/`);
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
  expect(page.url()).toBe(`${APP}/page2.html`);

  // Back from a fresh document load is an ordinary history step.
  await page.goto(`${APP}/`);
  await fixtureFrame(page);
  await page.goBack();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  expect(pathOf(page)).toBe("/page2.html");
  await page.goForward();
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  expect(pathOf(page)).toBe("/");

  // Back across an in-place hop restores the previous page in the iframe,
  // and the address bar never shows the prefix.
  await page
    .frameLocator("iframe#app")
    .locator("#same-origin-link")
    .click();
  await expect(
    page.frameLocator("iframe#app").locator("#page2-title"),
  ).toBeVisible();
  await page.evaluate(() => window.history.back());
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  expect(page.url()).not.toContain("/contract/web/");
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
