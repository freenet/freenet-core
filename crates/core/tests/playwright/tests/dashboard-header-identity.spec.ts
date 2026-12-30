import { test, expect, type Page } from "@playwright/test";

// Regression test for the dashboard header's Peer ID and Pub key (#4860).
//
// A page loaded before the node knows its identity shows "?" for both, with no
// copy buttons. The auto-refresh replaces <main>, and the header is outside it,
// so the "?" used to stay until a manual reload. Rust tests only see the
// markup; whether the refresh carries it over needs a browser.

const shellUrl = process.env.FREENET_SHELL_URL;
const dashboardUrl = shellUrl ? new URL("/", shellUrl).toString() : undefined;

test.skip(
  !shellUrl,
  "FREENET_SHELL_URL is not set: run via `cargo test --test playwright_shell`",
);

const FIELDS = [
  { id: "peer-id", value: "TestPeerId111" },
  { id: "pub-key", value: "TestPubKey222" },
];

/** Serve the node's own page with the header identity known or unknown. Only
 *  the two keys and their buttons are rewritten, so the markup under test stays
 *  the server's. Returns the count of requests received and answered. */
async function routeIdentity(page: Page, known: () => boolean) {
  const requests = { received: 0, answered: 0 };
  await page.route(dashboardUrl!, async (route) => {
    requests.received++;
    const response = await route.fetch();
    let body = await response.text();
    for (const { id, value } of FIELDS) {
      const field = new RegExp(
        `(<code class="pub-key" id="${id}"[^>]*>)[^<]*(</code>)(<button class="copy-btn".*?</button>)?`,
      );
      // Used only if this node does not know its identity and sent no button.
      const button =
        `<button class="copy-btn" onclick="copyToClipboard(document.` +
        `getElementById('${id}').textContent)">copy</button>`;
      if (!field.test(body)) throw new Error(`no #${id} in the dashboard HTML`);
      body = body.replace(field, (_m, open, close, serverButton) =>
        known()
          ? `${open}${value}${close}${serverButton ?? button}`
          : `${open}?${close}`,
      );
    }
    await route.fulfill({ response, body });
    requests.answered++;
  });
  return requests;
}

/** Run the page's clock until `n` more refreshes have been answered, instead of
 *  waiting five real seconds for each. It is not run forward while a request is
 *  open, so that a slow reply cannot reach the refresh's own time limit. */
async function refresh(
  page: Page,
  requests: { received: number; answered: number },
  n: number,
): Promise<void> {
  const target = requests.answered + n;
  await expect
    .poll(
      async () => {
        if (
          requests.answered < target &&
          requests.received === requests.answered
        ) {
          await page.clock.runFor(1000);
        }
        return requests.answered;
      },
      { intervals: [50] },
    )
    .toBeGreaterThanOrEqual(target);
}

test("the refresh fills in, and clears, the header identity", async ({
  page,
}) => {
  let known = false;
  const requests = await routeIdentity(page, () => known);
  await page.clock.install();
  await page.goto(dashboardUrl!, { waitUntil: "domcontentloaded" });
  for (const { id } of FIELDS) {
    await expect(page.locator(`#${id}`)).toHaveText("?");
    await expect(page.locator(`#${id} + .copy-btn`)).toHaveCount(0);
  }

  known = true;
  await refresh(page, requests, 1);
  for (const { id, value } of FIELDS) {
    await expect(page.locator(`#${id}`)).toHaveText(value);
    await expect(page.locator(`#${id} + .copy-btn`)).toHaveCount(1);
  }

  // The buttons must work, not only appear: record what they copy.
  await page.evaluate(() => {
    const w = window as unknown as {
      copied: string[];
      copyToClipboard: (text: string) => Promise<void>;
    };
    w.copied = [];
    w.copyToClipboard = (text) => {
      w.copied.push(text);
      return Promise.resolve();
    };
  });
  for (const { id } of FIELDS) {
    await page.locator(`#${id} + .copy-btn`).click();
  }
  expect(
    await page.evaluate(
      () => (window as unknown as { copied: string[] }).copied,
    ),
  ).toEqual(FIELDS.map((f) => f.value));

  // Later refreshes must not add a second button. The second response starts
  // only after the first one has been applied.
  await refresh(page, requests, 2);
  await expect(page.locator("header .copy-btn")).toHaveCount(FIELDS.length);

  // The node restarted and does not know its identity yet.
  known = false;
  await refresh(page, requests, 1);
  for (const { id } of FIELDS) {
    await expect(page.locator(`#${id}`)).toHaveText("?");
    await expect(page.locator(`#${id} + .copy-btn`)).toHaveCount(0);
  }
});
