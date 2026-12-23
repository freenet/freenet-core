import { test, expect, type Page } from "@playwright/test";

// Browser tests for the layout of the Diagnostics tab (#6927): the short first
// card, the folded "More counters" section, and the links that jump to each
// card. Which number goes where is covered in Rust
// (`home_page/diagnostics_tab_tests.rs`). What only a browser can show is that
// the section stays open across the 5 second refresh, that it works from the
// keyboard, and that a link lands on a card the reader can see.

const shellUrl = process.env.FREENET_SHELL_URL;
const origin = shellUrl ? new URL(shellUrl).origin : undefined;

test.skip(
  !shellUrl,
  "FREENET_SHELL_URL is not set — run via `cargo test --test playwright_shell`",
);

const counters = "#more-counters";
const firstRow = "#more-counters .counter >> nth=0";

/** Wait until the auto-refresh has replaced the contents of <main>. */
async function nextSwap(page: Page): Promise<void> {
  await page.evaluate(() => {
    const mark = document.createElement("span");
    mark.id = "pw-before-swap";
    document.querySelector("main")!.appendChild(mark);
  });
  await page.waitForFunction(
    () => document.getElementById("pw-before-swap") === null,
    undefined,
    { timeout: 20_000 },
  );
}

async function openDiagnostics(page: Page): Promise<void> {
  await page.goto(`${origin}/#diagnostics`, { waitUntil: "domcontentloaded" });
  await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
}

test.describe("Diagnostics tab layout", () => {
  test("the first card has two tiles and the counters start closed", async ({
    page,
  }) => {
    await openDiagnostics(page);
    await expect(
      page.locator("#dash-panel-diagnostics .diag-section").first(),
    ).toHaveAttribute("id", "diag-status");
    await expect(page.locator("#diag-status .metric-label")).toHaveText([
      "Peers",
      "Contracts hosted",
    ]);
    await expect(page.locator("#diag-status")).toContainText("GET requests");
    await expect(page.locator(counters)).not.toHaveAttribute("open", "");
    await expect(page.locator(firstRow)).toBeHidden();
  });

  test("More counters opens from the keyboard, explains each row, and stays open or closed across a refresh", async ({
    page,
  }) => {
    await openDiagnostics(page);
    const summary = page.locator(`${counters} > summary`);
    await summary.focus();
    await page.keyboard.press("Enter");
    await expect(page.locator(firstRow)).toBeVisible();

    // Every row carries its explanation as visible text, with no hover.
    const rows = await page.locator(`${counters} .counter`).count();
    expect(rows).toBeGreaterThan(0);
    for (let i = 0; i < rows; i++) {
      const note = page.locator(`${counters} .counter-note`).nth(i);
      await expect(note).toBeVisible();
      await expect(note).not.toBeEmpty();
    }

    await nextSwap(page);
    await expect(page.locator(firstRow)).toBeVisible();

    await summary.click();
    await expect(page.locator(firstRow)).toBeHidden();
    await nextSwap(page);
    await expect(page.locator(firstRow)).toBeHidden();
  });

  test("each link at the top jumps to its card, and Back returns", async ({
    page,
  }) => {
    await page.setViewportSize({ width: 390, height: 500 });
    await openDiagnostics(page);
    const links = page.locator(".diag-jump a");
    const count = await links.count();
    expect(count).toBeGreaterThan(1);
    for (let i = 0; i < count; i++) {
      const target = await links.nth(i).getAttribute("href");
      await links.nth(i).click();
      await expect(page).toHaveURL(`${origin}/${target}`);
      await expect(page.locator(target!)).toBeInViewport();
      await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
    }
    // A refresh keeps the reader on this tab, at this address.
    await nextSwap(page);
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();

    for (let i = 0; i < count; i++) await page.goBack();
    await expect(page).toHaveURL(`${origin}/#diagnostics`);
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
  });

  test("the More counters link opens the section, also a second time", async ({
    page,
  }) => {
    await openDiagnostics(page);
    const link = page.locator('.diag-jump a[href="#diag-counters"]');
    await link.click();
    await expect(page.locator(firstRow)).toBeVisible();
    await page.locator(`${counters} > summary`).click();
    await expect(page.locator(firstRow)).toBeHidden();
    // The address already ends in #diag-counters, so no hashchange fires.
    await link.click();
    await expect(page.locator(firstRow)).toBeVisible();
  });

  test("a shared link to a card opens the Diagnostics tab at that card", async ({
    page,
  }) => {
    await page.setViewportSize({ width: 390, height: 500 });
    await page.goto(`${origin}/#diag-counters`, {
      waitUntil: "domcontentloaded",
    });
    await expect(page.locator("#dash-tab-diagnostics")).toHaveAttribute(
      "aria-selected",
      "true",
    );
    await expect(page.locator("#diag-counters")).toBeInViewport();
    await expect(page.locator(firstRow)).toBeVisible();
  });

  test("the open counters do not make a phone page scroll sideways", async ({
    page,
  }) => {
    await page.setViewportSize({ width: 320, height: 800 });
    await page.goto(`${origin}/#diag-counters`, {
      waitUntil: "domcontentloaded",
    });
    await expect(page.locator(firstRow)).toBeVisible();
    const { scrollWidth, clientWidth } = await page.evaluate(() => ({
      scrollWidth: document.documentElement.scrollWidth,
      clientWidth: document.documentElement.clientWidth,
    }));
    expect(scrollWidth).toBeLessThanOrEqual(clientWidth);
  });
});
