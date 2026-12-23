import { test, expect, type Page } from "@playwright/test";

// What the dashboard says when the node stops answering while the page is open.
//
// It used to say nothing: `fetchAndSwapDashboard` (dashboard.js) wrote a failed
// refresh to the console and left the last good state up, so a crashed node
// still read "Connected to 55 peers". These run in a browser because the
// behaviour is all browser: fetch failures, the tab title and icon, a sticky
// banner, and how often a live region changes. The counting rule on its own is
// tested in `src/server/connection_monitor.test.mjs`.
//
// The node under test is shared by every spec, so it is not stopped. Instead the
// page's refresh request is refused, left hanging, or answered by a stand-in
// for a proxy whose node is down. The page clock is driven by hand so that the
// five-second refreshes do not cost real time.

const shellUrl = process.env.FREENET_SHELL_URL;
const origin = shellUrl ? new URL(shellUrl).origin : undefined;

test.skip(
  !shellUrl,
  "FREENET_SHELL_URL is not set — run via `cargo test --test playwright_shell`",
);

type Reply = "answer" | "refuse" | "hang" | "bad gateway";

/// Open `path`, then take over its refresh requests. `replies` is consumed one
/// refresh at a time; when it runs out, `link.then` applies.
async function openWithLink(page: Page, path = "/") {
  const link = { attempts: 0, replies: [] as Reply[], then: "answer" as Reply };
  await page.clock.install();
  await page.goto(`${origin}${path}`, { waitUntil: "domcontentloaded" });
  await page.route(
    (url) => url.origin === origin && url.pathname === path,
    async (route) => {
      const reply = link.replies.shift() ?? link.then;
      link.attempts++;
      if (reply === "refuse") return route.abort("connectionrefused");
      if (reply === "hang") return;
      if (reply === "bad gateway") {
        return route.fulfill({
          status: 502,
          contentType: "text/html",
          body: "<title>502 Bad Gateway</title><main>Bad Gateway</main>",
        });
      }
      return route.continue();
    },
  );
  // Every text the banner has ever shown, however briefly. A screen reader
  // announces a live region when it changes, so this is also what it hears.
  await page.evaluate(() => {
    const w = window as unknown as { bannerLog: string[] };
    w.bannerLog = [];
    const banner = document.getElementById("connection-banner");
    if (!banner) return;
    new MutationObserver(() => {
      w.bannerLog.push(banner.hidden ? "" : (banner.textContent ?? ""));
    }).observe(banner, {
      attributes: true,
      childList: true,
      characterData: true,
      subtree: true,
    });
  });
  return link;
}

type Link = Awaited<ReturnType<typeof openWithLink>>;

const bannerLog = (page: Page) =>
  page.evaluate(() => (window as unknown as { bannerLog: string[] }).bannerLog);

/// Let page time run until `n` refreshes in total have been sent.
async function untilAttempts(page: Page, link: Link, n: number) {
  await expect
    .poll(
      async () => {
        await page.clock.runFor(1000);
        return link.attempts;
      },
      { intervals: [50] },
    )
    .toBeGreaterThanOrEqual(n);
}

/// Let page time run until the banner shows.
async function untilBanner(page: Page) {
  await expect
    .poll(
      async () => {
        await page.clock.runFor(1000);
        return page.locator("#connection-banner").isVisible();
      },
      { intervals: [50] },
    )
    .toBe(true);
}

const iconHref = (page: Page) =>
  page.evaluate(
    () => document.querySelector('link[rel="icon"]')?.getAttribute("href"),
  );

test.describe("dashboard when the node stops answering", () => {
  test("says so, once, in the page and in the tab, and recovers by itself", async ({
    page,
  }) => {
    const link = await openWithLink(page);
    const banner = page.locator("#connection-banner");
    await expect(banner).toBeHidden();
    const title = await page.title();
    const icon = await iconHref(page);
    await expect(page.locator(".uptime")).toHaveText(/^Up /);

    link.then = "refuse";
    await untilBanner(page);
    expect(link.attempts).toBe(3);

    // Found by role: the banner has to be exposed as an alert, not only styled.
    await expect(
      page.getByRole("alert").filter({ hasText: "cannot reach" }),
    ).toHaveText(
      /^This page cannot reach the Freenet node\. The node last answered .*\d.*, and the numbers below are from then\. This page will update by itself when the node answers again\.$/,
    );
    await expect(page).toHaveTitle("⚠ Node not responding");
    expect(await iconHref(page)).not.toBe(icon);
    await expect(page.locator(".uptime")).toHaveText("Not responding");

    // Further failed retries leave the banner alone. The MutationObserver
    // batches one announcement into one entry.
    await untilAttempts(page, link, 7);
    expect(await bannerLog(page)).toHaveLength(1);

    // Mark <main> to prove that recovery also brings the numbers up to date.
    await page.evaluate(() => {
      document.querySelector("main")!.innerHTML = '<p id="pw-old">old</p>';
    });
    link.then = "answer";
    await untilAttempts(page, link, link.attempts + 1);
    await expect(banner).toBeHidden();
    await expect(page.locator("#pw-old")).toHaveCount(0);
    await expect(page).toHaveTitle(title);
    expect(await iconHref(page)).toBe(icon);
    await expect(page.locator(".uptime")).toHaveText(/^Up /);
  });

  test("ignores one failed refresh, and two in a row", async ({ page }) => {
    const link = await openWithLink(page);
    // The control: the element under observation exists.
    await expect(page.locator("#connection-banner")).toHaveCount(1);
    link.replies = [
      "refuse",
      "answer",
      "refuse",
      "refuse",
      "answer",
      "refuse",
      "refuse",
      "answer",
    ];
    await untilAttempts(page, link, 9);
    expect(await bannerLog(page)).toEqual([]);
    await expect(page).not.toHaveTitle(/not responding/);
  });

  test("notices a node that accepts the request and never replies", async ({
    page,
  }) => {
    const link = await openWithLink(page);
    link.then = "hang";
    await untilBanner(page);
    expect(link.attempts).toBe(3);
    link.then = "answer";
    await untilAttempts(page, link, 4);
    await expect(page.locator("#connection-banner")).toBeHidden();
  });

  test("does not take a proxy's error page for the dashboard", async ({
    page,
  }) => {
    const link = await openWithLink(page);
    link.then = "bad gateway";
    await untilBanner(page);
    await expect(page).toHaveTitle("⚠ Node not responding");
    await expect(page.locator("main")).not.toContainText("Bad Gateway");
    await expect(page.locator("#dash-panel-apps")).toBeVisible();
  });

  test("covers the pages below the dashboard too", async ({ page }) => {
    const link = await openWithLink(page, "/routing");
    const title = await page.title();
    link.then = "refuse";
    await untilBanner(page);
    await expect(page).toHaveTitle("⚠ Node not responding");
    const lostIcon = await iconHref(page);
    expect(lostIcon).toContain("data:image/svg+xml");

    link.then = "answer";
    await untilAttempts(page, link, link.attempts + 1);
    await expect(page.locator("#connection-banner")).toBeHidden();
    await expect(page).toHaveTitle(title);
    // This page declares no icon of its own, so the warning one must go.
    expect(await iconHref(page)).not.toBe(lostIcon);
  });

  test("a background tab finds out within two minutes", async ({ page }) => {
    // Hidden tabs refresh once a minute, so three failures at that pace would
    // take three. After the first one the page retries at the visible pace.
    await page.addInitScript(() => {
      Object.defineProperty(document, "hidden", { get: () => true });
    });
    const link = await openWithLink(page);
    link.then = "refuse";
    const start = await page.evaluate(() => Date.now());
    await untilBanner(page);
    const took = (await page.evaluate(() => Date.now())) - start;
    expect(took).toBeGreaterThan(55_000); // it really was on the slow cadence
    expect(took).toBeLessThan(120_000);
  });

  test("stays in view when the reader has scrolled down", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 500 });
    const link = await openWithLink(page);
    await page.evaluate(() => window.scrollTo(0, 600));
    expect(await page.evaluate(() => window.scrollY)).toBeGreaterThan(300);
    link.then = "refuse";
    await untilBanner(page);
    await expect(page.locator("#connection-banner")).toBeInViewport({
      ratio: 1,
    });
    // And it does not push a phone sideways.
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= window.innerWidth,
      ),
    ).toBe(true);
  });
});
