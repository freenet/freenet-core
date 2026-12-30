import { test, expect, type Page } from "@playwright/test";

// Hosted identity handoff, in a real browser (crates/core/src/server/
// identity_handoff.rs and path_handlers/assets/identity_handoff_*.js).
//
// Run only by `identity_handoff_via_playwright` in
// crates/core/tests/playwright_shell.rs, which starts a hosted node with
//   identity-handoff-source  = https://web.example.test, https://try.example.test
//   identity-handoff-origins = https://web.example.test, https://river.example.test
// so web. asks try., and river. asks web. first and then try.; try. and web. are the node's own hosts and river., app. (same site,
// not allowlisted) and app.other.test (another site) are custom domains mapped
// to the fixture by the test DNS. The browser reaches every name through the
// TLS proxy's CONNECT tunnel (FREENET_HTTP_PROXY), so origins carry no port,
// as behind a front end on 443.
//
// The first test is also the storage-partitioning check: the handoff only
// works if an iframe of try.example.test inside web.example.test sees
// try.example.test's own localStorage, which holds only while the two are the
// same site and the engine does not partition same-site frames.
//
// Tagged @identity-handoff: the other passes exclude it.

const proxy = process.env.FREENET_HTTP_PROXY;
const key = process.env.FREENET_CONTRACT_KEY;
const SOURCE = "https://try.example.test";
const WEB = "https://web.example.test";
const RIVER = "https://river.example.test";
// A custom domain on the same site that is NOT allowlisted.
const SAME_SITE_CUSTOM = "https://app.example.test";
// A third-party custom domain on another site.
const THIRD_PARTY = "https://app.other.test";
const TOKEN_KEY = "__freenet_user_token__";
const HANDOFF_PATH = "/v1/hosted/handoff";

test.use({
  proxy: proxy ? { server: proxy } : undefined,
  ignoreHTTPSErrors: true,
});

test.beforeEach(() => {
  if (!proxy || !key) {
    throw new Error(
      "identity-handoff.spec.ts needs FREENET_HTTP_PROXY and " +
        "FREENET_CONTRACT_KEY from identity_handoff_via_playwright " +
        "(playwright_shell.rs)",
    );
  }
});

function shellUrl(origin: string): string {
  return `${origin}/v1/contract/web/${key}/`;
}

/** Open the shell, wait for the app, return this origin's stored key. */
async function shellToken(page: Page, url: string): Promise<string | null> {
  await page.goto(url);
  await expect(page.locator("iframe#app")).toBeAttached();
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  return page.evaluate((k) => localStorage.getItem(k), TOKEN_KEY);
}

/** The key stored on the source origin, read without minting one. */
async function sourceToken(page: Page): Promise<string | null> {
  await page.goto(`${SOURCE}${HANDOFF_PATH}`);
  return page.evaluate((k) => localStorage.getItem(k), TOKEN_KEY);
}

/**
 * A page at `origin` (served by Playwright, not by the node) that frames the
 * handoff page exactly as the receiving shell does and records every message
 * it gets back. With `expectReply`, returns them once one has arrived;
 * otherwise returns them after a fixed 3 s, since none should arrive.
 */
async function probeFrom(
  page: Page,
  origin: string,
  expectReply = false,
  source = SOURCE,
): Promise<unknown[]> {
  const url = `${origin}/handoff-probe`;
  await page.unroute(url);
  await page.route(url, (route) =>
    route.fulfill({
      status: 200,
      contentType: "text/html",
      body: `<!DOCTYPE html><html><body><script>
        window.__got = [];
        window.addEventListener('message', function (ev) {
          window.__got.push({ origin: ev.origin, data: ev.data });
        });
        var f = document.createElement('iframe');
        f.addEventListener('load', function () {
          try {
            f.contentWindow.postMessage(
              { type: 'freenet-identity-handoff-request' }, '*');
          } catch (e) {}
        });
        f.src = ${JSON.stringify(source + HANDOFF_PATH)};
        document.body.appendChild(f);
      </script></body></html>`,
    }),
  );
  await page.goto(url);
  const got = () =>
    page.evaluate(() => (window as unknown as { __got: unknown[] }).__got);
  if (expectReply) {
    // The positive control: wait for the reply rather than a fixed time.
    await expect.poll(async () => (await got()).length).toBeGreaterThan(0);
  } else {
    // Nothing should arrive, so there is nothing to wait for but time.
    await page.waitForTimeout(3000);
  }
  return got();
}

/** Probe from each origin at once, in tabs that share `page`'s storage, since
 *  each probe that must get nothing takes the full 3 s. */
async function expectNoReply(
  page: Page,
  origins: string[],
  source = SOURCE,
): Promise<void> {
  await Promise.all(
    origins.map(async (origin) => {
      const tab = await page.context().newPage();
      expect(await probeFrom(tab, origin, false, source), origin).toEqual([]);
      await tab.close();
    }),
  );
}

test("@identity-handoff a key on the source origin is adopted on web. and river.", async ({
  page,
}) => {
  const t = await shellToken(page, shellUrl(SOURCE));
  expect(t, "the source shell mints a key").toBeTruthy();

  expect(await shellToken(page, shellUrl(WEB))).toBe(t);
  // river. is a custom domain: the app is at its root.
  expect(await shellToken(page, `${RIVER}/`)).toBe(t);
});

// In production visits to try. are redirected to web. (since 2026-12-24), so a new
// visitor's key is made on web. and try. never has one.
test("@identity-handoff a key made on web. is adopted on river.", async ({
  page,
}) => {
  const w = await shellToken(page, shellUrl(WEB));
  expect(w, "web. mints a key").toBeTruthy();
  expect(await sourceToken(page), "try. has none").toBeNull();
  expect(await shellToken(page, `${RIVER}/`)).toBe(w);
});

test("@identity-handoff a key only on try. reaches river. without a visit to web.", async ({
  page,
}) => {
  const t = await shellToken(page, shellUrl(SOURCE));
  expect(t).toBeTruthy();
  expect(await shellToken(page, `${RIVER}/`)).toBe(t);
  expect(await shellToken(page, shellUrl(WEB))).toBe(t);
});

test("@identity-handoff different keys on web. and try.: river. gets web.'s", async ({
  page,
}) => {
  const w = await shellToken(page, shellUrl(WEB));
  const t = await shellToken(page, shellUrl(SOURCE));
  expect(w).toBeTruthy();
  expect(t).toBeTruthy();
  expect(t).not.toBe(w);
  expect(await shellToken(page, `${RIVER}/`)).toBe(w);
});

test("@identity-handoff no key anywhere: river. asks both and mints its own at once", async ({
  page,
}) => {
  const asked: string[] = [];
  page.on("request", (r) => {
    if (r.url().includes(HANDOFF_PATH)) asked.push(new URL(r.url()).origin);
  });
  // Hold back the timers' limits: with every source answering, the shell must
  // not need one. A wait that ran into a limit would never end here.
  await page.addInitScript(() => {
    const real = window.setTimeout;
    (window as unknown as { setTimeout: unknown }).setTimeout = (
      f: TimerHandler,
      ms?: number,
      ...rest: unknown[]
    ) =>
      real(
        f,
        window.top === window && (ms === 5000 || ms === 1000) ? 600000 : ms,
        ...rest,
      );
  });
  const r = await shellToken(page, `${RIVER}/`);
  expect(r, "river. mints a key").toBeTruthy();
  expect(asked.sort()).toEqual([SOURCE, WEB]);
});

test("@identity-handoff web. not answering: river. still gets try.'s key", async ({
  page,
}) => {
  const t = await shellToken(page, shellUrl(SOURCE));
  expect(t).toBeTruthy();
  // Never fulfilled: the frame does not load, so the load limit ends the wait.
  await page.route(`${WEB}${HANDOFF_PATH}`, () => {});
  expect(await shellToken(page, `${RIVER}/`)).toBe(t);
});

test("@identity-handoff a shell that already has a key does not load the handoff page", async ({
  page,
}) => {
  await shellToken(page, shellUrl(SOURCE));
  await shellToken(page, shellUrl(WEB));
  const handoffLoads: string[] = [];
  page.on("request", (r) => {
    if (r.url().includes(HANDOFF_PATH)) handoffLoads.push(r.url());
  });
  await shellToken(page, shellUrl(WEB));
  expect(handoffLoads).toEqual([]);
});

test("@identity-handoff no key on the source: the receiver mints its own, and later keeps it", async ({
  page,
}) => {
  const w = await shellToken(page, shellUrl(WEB));
  expect(w, "web. mints a key when the source has none").toBeTruthy();
  expect(
    await sourceToken(page),
    "the handoff page never mints on the source",
  ).toBeNull();

  const t = await shellToken(page, shellUrl(SOURCE));
  expect(t).toBeTruthy();
  expect(t).not.toBe(w);
  // web. already had a key: it is never overwritten.
  expect(await shellToken(page, shellUrl(WEB))).toBe(w);
});

test("@identity-handoff New ID on a receiving origin does not fetch the old key back", async ({
  page,
}) => {
  const t = await shellToken(page, shellUrl(SOURCE));
  expect(await shellToken(page, shellUrl(WEB))).toBe(t);
  // The handoff above already recorded that it ran. Clear that record, so the
  // only thing that can stop the reload from fetching `t` again is New ID
  // itself recording it.
  await page.evaluate(() =>
    localStorage.removeItem("__freenet_identity_handoff__"),
  );

  const handoffLoads: string[] = [];
  page.on("request", (r) => {
    if (r.url().includes(HANDOFF_PATH)) handoffLoads.push(r.url());
  });
  page.once("dialog", (d) => d.accept());
  await page.locator("#fnacctbtn").click();
  const reloaded = page.waitForEvent(
    "framenavigated",
    (f) => f === page.mainFrame(),
  );
  await page.locator("#fnnewid").click();
  await reloaded;
  await expect
    .poll(() => page.evaluate((k) => localStorage.getItem(k), TOKEN_KEY), {
      message: "the reload mints a fresh key",
    })
    .not.toBeNull();
  await expect(page.frameLocator("iframe#app").locator("#title")).toBeVisible();
  const fresh = await page.evaluate((k) => localStorage.getItem(k), TOKEN_KEY);
  expect(fresh).not.toBe(t);
  expect(handoffLoads, "the reload does not load the handoff page").toEqual([]);
});

test("@identity-handoff only an allowlisted parent gets the key", async ({
  page,
}) => {
  const t = await shellToken(page, shellUrl(SOURCE));
  expect(t).toBeTruthy();

  // Positive control: the probe works from an allowlisted origin, so the
  // negative cases below fail for the origin and not for the harness.
  const allowed = await probeFrom(page, WEB, true);
  expect(allowed).toEqual([
    { origin: SOURCE, data: { type: "freenet-identity-handoff", token: t } },
  ]);

  await expectNoReply(page, [
    // Same site (storage would be shared) but not allowlisted.
    "https://evil.example.test",
    // Another site.
    "https://evil.other.test",
  ]);
});

test("@identity-handoff web. as a source gives its key only to river.", async ({
  page,
}) => {
  const t = await shellToken(page, shellUrl(WEB));
  expect(t).toBeTruthy();
  expect(await probeFrom(page, RIVER, true, WEB)).toEqual([
    { origin: WEB, data: { type: "freenet-identity-handoff", token: t } },
  ]);
  await expectNoReply(
    page,
    [
      "https://evil.example.test",
      "https://evil.other.test",
      SAME_SITE_CUSTOM,
      SOURCE,
    ],
    WEB,
  );
});

test("@identity-handoff custom domains not on the allowlist never receive the key", async ({
  page,
}) => {
  const t = await shellToken(page, shellUrl(SOURCE));
  expect(t).toBeTruthy();

  for (const origin of [THIRD_PARTY, SAME_SITE_CUSTOM]) {
    const handoffLoads: string[] = [];
    const onRequest = (r: { url(): string }) => {
      if (r.url().includes(HANDOFF_PATH)) handoffLoads.push(r.url());
    };
    page.on("request", onRequest);
    const resp = await page.request.get(`${origin}/`);
    expect(await resp.text()).not.toContain("freenetIdentityHandoff(");
    const got = await shellToken(page, `${origin}/`);
    page.off("request", onRequest);
    expect(got, `${origin} mints its own key`).toBeTruthy();
    expect(got, `${origin} must not get the source key`).not.toBe(t);
    expect(handoffLoads, `${origin} never loads the handoff page`).toEqual([]);
  }
});
