import { test, expect, type Browser, type Frame, type Page } from "@playwright/test";

// A hosted node at its active-user cap (#5773), in a real browser.
//
// Runs only in the busy-page pass of the Rust harness
// (crates/core/tests/playwright_shell.rs, `hosted_busy_page_via_playwright`),
// which serves the fixture from a hosted node with
// `hosted-max-active-users = 1` behind the TLS proxy. With a cap of 1 a new
// visitor's page load is refused once one user is connected, and a new user's
// connection is refused once two are (the cap plus its headroom).
//
// Why a browser test: the Rust tests prove what the node returns and the Node
// unit test runs the busy page's script against a stub DOM. Neither shows
// that a real engine runs that script under the page's CSP hash, or that the
// shell turns a refused connection (close code 4401) into a reload that lands
// on the busy page.

const shellUrl = process.env.FREENET_SHELL_URL;

test.beforeAll(() => {
  if (!shellUrl) {
    throw new Error(
      "FREENET_SHELL_URL is not set. These tests are normally driven by the " +
        "Rust harness (crates/core/tests/playwright_shell.rs).",
    );
  }
});

function commandSocketUrl(): string {
  const u = new URL(shellUrl!);
  const scheme = u.protocol === "https:" ? "wss" : "ws";
  return `${scheme}://${u.host}/v1/contract/command?encodingProtocol=native`;
}

async function newPage(browser: Browser): Promise<Page> {
  const context = await browser.newContext({ ignoreHTTPSErrors: true });
  return context.newPage();
}

// The shell, with the fixture loaded in its sandboxed frame.
async function loadShell(page: Page): Promise<Frame> {
  const response = await page.goto(shellUrl!);
  expect(response?.status(), "the shell is served below the cap").toBe(200);
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  const frame = page.frames().find((f) => f !== page.mainFrame());
  expect(frame, "the sandboxed app frame must exist").toBeTruthy();
  return frame!;
}

// Opens an app socket through the shell (`WebSocket` in the frame is the
// injected shim) and keeps it on `window.__ws`.
async function openSocket(frame: Frame): Promise<string> {
  return frame.evaluate(
    (url: string) =>
      new Promise<string>((resolve) => {
        const ws = new WebSocket(url);
        (window as any).__ws = ws;
        const timer = setTimeout(() => resolve("timeout"), 15_000);
        ws.onopen = () => {
          clearTimeout(timer);
          resolve("open");
        };
        ws.onclose = (e: CloseEvent) => {
          clearTimeout(timer);
          resolve(`closed ${e.code}`);
        };
      }),
    commandSocketUrl(),
  );
}

// The busy page's markup leaves the retry link empty; only its script fills
// it in. A filled link is therefore proof the script ran under the CSP.
async function expectBusyPage(page: Page, query: string, hash: string) {
  const shell = new URL(shellUrl!);
  await expect(page.locator("h1")).toHaveText("This server is busy right now");
  await expect(page.getByRole("link", { name: "Get Freenet (free)" })).toHaveAttribute(
    "href",
    "https://freenet.org/quickstart/",
  );
  const retry = await page.locator("#retry").getAttribute("href");
  expect(retry, "the busy page script must run under its CSP hash").toBe(
    `${shell.origin}${shell.pathname}${query}${hash}`,
  );
  const local = await page.locator("#local").getAttribute("href");
  expect(local).toBe(`http://127.0.0.1:7509${shell.pathname}${query}${hash}`);
}

test("@busy-page a visitor past the cap gets the busy page, and its retry link gets them in", async ({
  browser,
}) => {
  test.setTimeout(180_000);
  const cspErrors: string[] = [];

  // Three visitors load the shell while nobody is connected.
  const [late, first, second] = await Promise.all([
    newPage(browser),
    newPage(browser),
    newPage(browser),
  ]);
  for (const page of [late, first, second]) {
    page.on("console", (m) => {
      if (/Content.Security.Policy|CSP/i.test(m.text())) cspErrors.push(m.text());
    });
  }
  const lateFrame = await loadShell(late);
  const firstFrame = await loadShell(first);
  const secondFrame = await loadShell(second);

  // Two connect: the cap plus its headroom.
  expect(await openSocket(firstFrame)).toBe("open");
  expect(await openSocket(secondFrame)).toBe("open");

  // The third is refused with 4401; the shell reloads it with its recovery
  // stamp, and the page gate turns that reload into the busy page.
  const busyReload = late.waitForResponse(
    (r) => r.request().isNavigationRequest() && r.url().includes("_freload="),
    { timeout: 30_000 },
  );
  // Not awaited: the reload replaces the document this runs in.
  void lateFrame
    .evaluate((url: string) => {
      new WebSocket(url);
    }, commandSocketUrl())
    .catch(() => {});
  const reload = await busyReload;
  expect(reload.status()).toBe(503);
  expect(reload.headers()["retry-after"]).toBe("120");
  await expectBusyPage(late, "", "");

  // A new visitor arriving with a query and a fragment.
  const visitor = await newPage(browser);
  visitor.on("console", (m) => {
    if (/Content.Security.Policy|CSP/i.test(m.text())) cspErrors.push(m.text());
  });
  const response = await visitor.goto(`${shellUrl}?x=1&_freload=1-1#room/5`);
  expect(response?.status()).toBe(503);
  await expectBusyPage(visitor, "?x=1", "#room/5");

  // Both connected users leave; the retry link then reaches the app.
  await first.context().close();
  await second.context().close();
  // Each attempt clicks the retry link only while the busy page is showing,
  // so a slow first load of the app does not leave a click waiting for a link
  // the shell does not have.
  await expect(async () => {
    const retry = visitor.locator("#retry");
    if (await retry.isVisible()) await retry.click({ timeout: 5_000 });
    await expect(visitor.frameLocator("iframe#app").locator("#title")).toBeVisible({
      timeout: 10_000,
    });
  }).toPass({ timeout: 90_000 });
  expect(new URL(visitor.url()).searchParams.get("x")).toBe("1");

  // Firefox reports a violation here as a console error (its automatic
  // /favicon.ico request was one, before the page declared an icon).
  expect(cspErrors, "no CSP violation on the busy page or the shell").toEqual([]);

  await late.context().close();
  await visitor.context().close();
});
