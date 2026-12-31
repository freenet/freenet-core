import { test, expect, type Page } from "@playwright/test";

// An app whose signing key changes gets a new contract id and so a new address.
// Its old address is then sealed with a page that forwards to the new one
// (freenet/freenet-core#6568). A sealed page can never be corrected, so what
// it relies on in the shell has to keep working: the `navigate` message to
// another contract, the `hash` message, and new-tab links.
//
// fixture-webapp/moved.html is that page, with the reasons for each part of
// it. The second app is the same fixture under another signing key
// (FREENET_SHELL_URL_B, or FREENET_CONTRACT_KEY_B in the hosted passes).

// Escapes, a `+`, and `?` and `/` in the fragment: any re-encoding shows.
const QUERY = "invitation=aB%2Bc%2F9%3D%3D&name=J%20D+x&e=%C3%A9";
const HASH = "#room=%F0%9F%98%80&t=a/b?c";

function required(name: string): string {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} is not set (see playwright_shell.rs)`);
  }
  return value;
}

const app = (page: Page) => page.frameLocator("iframe#app");

// Clicks the moved page's link and checks that a new tab shows the app at `url`.
async function opensNewAddress(page: Page, url: string) {
  const opened = page.waitForEvent("popup");
  await app(page).locator("#moved-link").click();
  const tab = await opened;
  await tab.waitForURL(url);
  await expect(app(tab).locator("#title")).toBeVisible();
  await tab.close();
}

// Opens the old app at `oldRoot` and then its moved page, and checks that the
// visitor arrives at `newRoot` with everything the link carried, and that Back
// leads out again.
async function forwardsAndLetsGo(
  page: Page,
  oldRoot: string,
  newRoot: string,
  newKey: string,
) {
  await page.goto(oldRoot);
  await expect(app(page).locator("#title")).toBeVisible();

  const query = `to=${newKey}&${QUERY}`;
  await page.goto(`${oldRoot}moved.html?${query}${HASH}`);
  await page.waitForURL(`${newRoot}?${query}${HASH}`);
  await expect(app(page).locator("#title")).toBeVisible();
  // The new app sees them too, not only the address bar.
  const seen = await app(page)
    .locator("#title")
    .evaluate(() => location.search + location.hash);
  expect(seen).toBe(`?__sandbox=1&${query}${HASH}`);

  // Back shows the moved page at rest. Forwarding again would trap the visitor.
  await page.goBack();
  await expect(app(page).locator("#status")).toHaveText("stopped");
  await expect(page).toHaveURL(`${oldRoot}moved.html?${query}${HASH}&fn-moved`);
  // Its link carries everything too, without the marker.
  await opensNewAddress(page, `${newRoot}?${query}${HASH}`);
  await page.goBack();
  await expect(page).toHaveURL(oldRoot);
  await expect(app(page).locator("#title")).toBeVisible();
}

test("an app's old address forwards to its new one, and Back leads out", async ({
  page,
}) => {
  const newRoot = required("FREENET_SHELL_URL_B");
  const newKey = new URL(newRoot).pathname.split("/")[4];
  await forwardsAndLetsGo(page, required("FREENET_SHELL_URL"), newRoot, newKey);
});

test("a link too long to forward still opens the new address from the moved page", async ({
  page,
}) => {
  const newRoot = required("FREENET_SHELL_URL_B");
  const newKey = new URL(newRoot).pathname.split("/")[4];
  const query = `to=${newKey}&invitation=${"a".repeat(6000)}`;
  await page.goto(`${required("FREENET_SHELL_URL")}moved.html?${query}`);
  await expect(app(page).locator("#status")).toHaveText("too long");
  await opensNewAddress(page, `${newRoot}?${query}`);
});

test("another old link opened on the stopped page forwards to its own fragment", async ({
  page,
}) => {
  const newRoot = required("FREENET_SHELL_URL_B");
  const newKey = new URL(newRoot).pathname.split("/")[4];
  const moved = `${required("FREENET_SHELL_URL")}moved.html?to=${newKey}`;
  await page.goto(`${moved}#room=A&fn-moved`);
  await expect(app(page).locator("#status")).toHaveText("stopped");
  // Only the fragment differs, so the browser does not load the page again.
  await page.evaluate((url) => location.assign(url), `${moved}#room=B`);
  await page.waitForURL(`${newRoot}?to=${newKey}#room=B`);
  await expect(app(page).locator("#title")).toBeVisible();
});

test("@hosted an app's old address forwards to its new one, and Back leads out", async ({
  page,
}) => {
  const oldRoot = required("FREENET_SHELL_URL");
  const newKey = required("FREENET_CONTRACT_KEY_B");
  const newRoot = new URL(`/v1/contract/web/${newKey}/`, oldRoot).href;
  await forwardsAndLetsGo(page, oldRoot, newRoot, newKey);
});

test.describe("on a custom domain", () => {
  const proxy = process.env.FREENET_HTTP_PROXY;
  test.use({
    proxy: proxy ? { server: proxy } : undefined,
    ignoreHTTPSErrors: true,
  });

  // The domain still names the old app until its owner changes the DNS record.
  test("@custom-domain an app's old address forwards to its new one on the public origin, and Back leads out", async ({
    page,
  }) => {
    required("FREENET_HTTP_PROXY");
    const newKey = required("FREENET_CONTRACT_KEY_B");
    await forwardsAndLetsGo(
      page,
      "https://app.example.test/",
      `https://try.example.test/v1/contract/web/${newKey}/`,
      newKey,
    );
  });
});
