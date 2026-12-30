import { test, expect, type Page } from "@playwright/test";

// The app list on the Apps tab, and finding a known app by name in a contract
// table (`home_page/known_apps.rs`, `style.css`, `dashboard.js`).

const shellUrl = process.env.FREENET_SHELL_URL;
const origin = shellUrl ? new URL(shellUrl).origin : undefined;

const RIVER = "raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv";

test.skip(
  !shellUrl,
  "FREENET_SHELL_URL is not set: run via `cargo test --test playwright_shell`",
);

/* The key cell the node renders for River. Pinned to the Rust output by
   `playwright_row_matches_the_rendered_row` in `known_apps.rs`. */
const RIVER_CELL =
  // prettier-ignore
  '<td title="raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv" data-sort="raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv"><a href="/contract/raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv" class="key-link"><span class="known-name">River Chat</span> <code>raAqMhMG7KUp...</code></a><button type="button" class="copy-key" data-copy="raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv" title="Copy contract key" aria-label="Copy contract key">⧉</button></td>';

function contractsCard(): string {
  let rows = `<tr>${RIVER_CELL}<td>1m</td></tr>`;
  for (let i = 0; i < 30; i++) {
    rows = `<tr><td><a href="/contract/OTHER${i}" class="key-link"><code>OTHER${i}...</code></a></td><td>1m</td></tr>${rows}`;
  }
  return (
    '<div class="card"><div class="table-filter" data-filter-for="contracts">' +
    '<input type="search" class="tf-input" aria-label="Filter contracts">' +
    '<span class="tf-status" role="status" aria-live="polite"></span>' +
    '<button type="button" class="tf-toggle" hidden aria-expanded="false"></button></div>' +
    '<div class="table-wrap"><table class="sortable" data-table-id="contracts">' +
    '<thead><tr><th data-sort-type="text">Contract</th><th>Subscribed</th></tr></thead>' +
    `<tbody>${rows}</tbody></table></div></div>`
  );
}

/* Put the card into every response for the page, so the 5s refresh rebuilds it
   as it would a server-rendered one. */
async function routeContractsCard(page: Page): Promise<void> {
  await page.route(`${origin}/`, async (route) => {
    const response = await route.fetch();
    const body = await response.text();
    const marker = 'aria-labelledby="dash-tab-diagnostics" hidden>';
    expect(body).toContain(marker);
    await route.fulfill({
      response,
      body: body.replace(marker, () => marker + contractsCard()),
    });
  });
}

test("each app's name is its link and stands out from links in the descriptions", async ({
  page,
}) => {
  await page.goto(`${origin}/`, { waitUntil: "domcontentloaded" });
  await expect(
    page.getByRole("heading", { name: "Apps", exact: true }),
  ).toBeVisible();
  // A refresh replaces the list, and a replaced element has no computed style.
  await page.route(`${origin}/`, (route) => route.abort());

  const items = page.locator(".app-list > li");
  expect(await items.count()).toBeGreaterThan(0);
  for (const item of await items.all()) {
    const name = item.locator("a.app-name");
    await expect(name).toHaveCount(1);
    await expect(name).toHaveAttribute(
      "href",
      /^\/v1\/contract\/web\/[1-9A-HJ-NP-Za-km-z]{43,44}\/$/,
    );
    await expect(item.locator(".note")).not.toBeEmpty();
  }

  const look = (selector: string) =>
    page
      .locator(selector)
      .first()
      .evaluate((el) => {
        const style = getComputedStyle(el);
        return {
          size: parseFloat(style.fontSize),
          weight: Number(style.fontWeight),
          color: style.color,
        };
      });
  const name = await look(".app-list a.app-name");
  const inline = await look(".app-list .note a");
  expect(name.size).toBeGreaterThan(inline.size);
  expect(name.weight).toBeGreaterThan(inline.weight);
  expect(name.color).not.toBe(inline.color);
});

test("clicking an app's name opens that app", async ({ page }) => {
  await page.route(`${origin}/v1/contract/web/${RIVER}/`, (route) =>
    route.fulfill({ contentType: "text/html", body: "<p>app</p>" }),
  );
  await page.goto(`${origin}/`, { waitUntil: "domcontentloaded" });
  await page.getByRole("link", { name: "River Chat", exact: true }).click();
  await expect(page).toHaveURL(`${origin}/v1/contract/web/${RIVER}/`);
});

test("filtering a contract table by app name finds the app", async ({
  page,
}) => {
  await routeContractsCard(page);
  await page.goto(`${origin}/#diagnostics`, { waitUntil: "domcontentloaded" });
  const rows = page.locator('table[data-table-id="contracts"] tbody tr');
  const river = rows.filter({ hasText: "River Chat" });
  // Past the 25-row collapse, so only the filter can reveal it.
  await expect(rows).toHaveCount(31);
  await expect(river).toBeHidden();

  await page.getByLabel("Filter contracts").fill("river chat");
  await expect(river).toBeVisible();
  await expect(rows.filter({ visible: true })).toHaveCount(1);
});
