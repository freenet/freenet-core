import { test, expect, type Locator, type Page } from "@playwright/test";

// Browser tests for reading and operating the dashboard while it refreshes
// (`home_page/assets/dashboard.js`): the refresh replaces everything inside
// <main>, so focus and selected text are lost unless the script keeps them.
// Rust tests see only markup; focus, selection and Tab order exist only in a
// real engine, and differ between engines.

const shellUrl = process.env.FREENET_SHELL_URL;
const origin = shellUrl ? new URL(shellUrl).origin : undefined;

test.skip(
  !shellUrl,
  "FREENET_SHELL_URL is not set: run via `cargo test --test playwright_shell`",
);

/* The harness node has no peers and no upload limit control, so its tables
   and limit buttons are absent. Serve some with the same markup. These tests
   in home_page.rs pin the class names and attributes used here:
     filter_fixture_markup_matches_table_filter_controls
     transfer_card_renders_live_bandwidth_presets_totals_and_hides_on_hosted
     telemetry_prompt_and_card_respect_hosted_prompted_and_restart_state

   `reversed` flips the row order, so a test can show that focus follows the
   row and not its position. The spacer makes the page tall enough to scroll. */
function fixtureHtml(reversed: boolean, limit: number): string {
  const rows = [1, 2, 3].map(
    (i) =>
      `<tr><td data-sort="peer-${i}"><a href="/peer/10.9.0.${i}:31337"><code>10.9.0.${i}:31337</code></a>` +
      `<button type="button" class="copy-key" data-copy="10.9.0.${i}">copy</button></td>` +
      `<td data-sort="${(i * 7) % 5}">${(i * 7) % 5}s</td></tr>`,
  );
  if (reversed) rows.reverse();
  return (
    '<div class="card" id="kbd-fixture"><h2>Fixture</h2>' +
    '<div class="table-wrap"><table class="sortable" data-table-id="kbd"><thead><tr>' +
    '<th data-sort-type="text"><button type="button" class="sort-btn">Address</button></th>' +
    '<th data-sort-type="num"><button type="button" class="sort-btn">Connected</button></th>' +
    `</tr></thead><tbody>${rows.join("")}</tbody></table></div>` +
    '<div class="bw-presets">' +
    '<button type="button" class="bw-preset" data-bw-cap="0">Unlimited</button>' +
    '<button type="button" class="bw-preset" data-bw-cap="500000">Low</button>' +
    `<button type="button" class="bw-preset bw-custom-open-btn${limit ? " bw-preset-active" : ""}" data-bw-current="${limit}">Custom</button>` +
    '<button type="button" class="bw-preset telemetry-choice-btn" data-telemetry-choice="false">Off</button>' +
    '<button type="button" class="bw-preset telemetry-choice-btn" data-telemetry-choice="true">On</button></div>' +
    '<details id="kbd-details"><summary>More</summary><a href="/routing">Inside</a> <span id="kbd-inside">Inside text</span></details>' +
    '<div style="height:3000px" aria-hidden="true"></div></div>'
  );
}

/* Put the fixture at the top of the Apps panel in every response, so the
   refresh destroys and rebuilds it as it does the node's own content. */
async function openDashboard(
  page: Page,
  customLimit = () => 0,
): Promise<void> {
  let served = 0;
  await page.route(`${origin}/`, async (route) => {
    const response = await route.fetch();
    const body = await response.text();
    // Search after <body>: the inlined script mentions these ids too.
    const panel = body.indexOf('id="dash-panel-apps"', body.indexOf("<body"));
    const at = body.indexOf(">", panel) + 1;
    if (panel < 0) throw new Error("no Apps panel to put the fixture in");
    const html = fixtureHtml(served++ % 2 === 1, customLimit());
    await route.fulfill({
      response,
      body: body.slice(0, at) + html + body.slice(at),
    });
  });
  await page.goto(`${origin}/`, { waitUntil: "domcontentloaded" });
}

/* Ask for a refresh now instead of waiting out the 5 s timer. This is the
   path a tab takes when it becomes visible again. */
async function requestRefresh(page: Page): Promise<void> {
  await page.evaluate(() =>
    document.dispatchEvent(new Event("visibilitychange")),
  );
}

/* Refresh and wait until <main> was replaced, plus two rendering frames so
   that a scroll the engine deferred has happened before anything is read. */
async function refresh(page: Page): Promise<void> {
  const swapped = markMain(page);
  await swapped.ready;
  await requestRefresh(page);
  await swapped.gone();
  await frames(page);
}

/* Put a mark in <main> that only a swap removes. */
function markMain(page: Page) {
  return {
    ready: page.evaluate(() => {
      const mark = document.createElement("span");
      mark.id = "pw-before-swap";
      document.querySelector("main")!.appendChild(mark);
    }),
    gone: () =>
      page.waitForFunction(
        () => document.getElementById("pw-before-swap") === null,
        undefined,
        { timeout: 20_000 },
      ),
  };
}

async function frames(page: Page): Promise<void> {
  await page.evaluate(
    () =>
      new Promise<void>((resolve) =>
        requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
      ),
  );
}

/* Read once, where `toBeFocused` would retry. The 5 s timer keeps running, and
   the fixture's rows swap back on every second refresh, so retrying would
   accept focus that went to the wrong row and came back. The same goes for
   anything else a later refresh would put right. */
const hasFocus = (target: Locator) =>
  target.evaluate((el) => el === document.activeElement);

const pausedNotice = (page: Page) =>
  page.getByText("Updates paused while text is selected");

async function selectText(page: Page, selector: string): Promise<string> {
  return page.evaluate((s) => {
    const sel = window.getSelection()!;
    sel.selectAllChildren(document.querySelector(s)!);
    return sel.toString();
  }, selector);
}

test.describe("dashboard focus across a refresh", () => {
  for (const [name, selector] of [
    ["a link", '#dash-panel-apps a:text-is("River Chat")'],
    ["a link in a table row that moved", 'a[href="/peer/10.9.0.1:31337"]'],
    ["one of several copy buttons", '.copy-key[data-copy="10.9.0.3"]'],
    ["the import button", ".import-open-btn"],
    ["the second column header", 'table[data-table-id="kbd"] th:nth-child(2) button'],
    ["a section heading", "#kbd-details > summary"],
    ["a link inside an opened section", "#kbd-details > a"],
  ] as const) {
    test(`${name} keeps focus and the page does not move`, async ({ page }) => {
      await openDashboard(page);
      if (selector.startsWith("#kbd-details > a")) {
        await page.locator("#kbd-details > summary").click();
      }
      const target = page.locator(selector);
      await target.focus();
      await frames(page);
      const before = await page.evaluate(() => window.scrollY);
      await refresh(page);
      expect(await hasFocus(target)).toBe(true);
      expect(await page.evaluate(() => window.scrollY)).toBe(before);

      // Scrolled out of view: focus stays, and must not pull the page back.
      await page.evaluate(() => {
        const top = document.activeElement!.getBoundingClientRect().top;
        const away = top + window.scrollY > 1500 ? 0 : 2000;
        window.scrollTo(0, away);
      });
      await frames(page);
      const away = await page.evaluate(() => {
        const r = document.activeElement!.getBoundingClientRect();
        return {
          y: window.scrollY,
          offScreen: r.bottom < 0 || r.top > window.innerHeight,
        };
      });
      expect(away.offScreen, "the element is still on screen").toBe(true);
      await refresh(page);
      expect(await hasFocus(target)).toBe(true);
      expect(await page.evaluate(() => window.scrollY)).toBe(away.y);
    });
  }

  test("a copy button used with the mouse does not keep an outline", async ({
    page,
  }) => {
    await openDashboard(page);
    const copy = page.locator('.copy-key[data-copy="10.9.0.3"]');
    await copy.click();
    await refresh(page);
    expect(await copy.evaluate((el) => getComputedStyle(el).outlineStyle)).toBe(
      "none",
    );
  });

  test("focus outside the main area is left alone", async ({ page }) => {
    await openDashboard(page);
    await page.locator("#dash-tab-apps").focus();
    await refresh(page);
    await expect(page.locator("#dash-tab-apps")).toBeFocused();
  });

  test("a wide table stays scrolled to the focused header", async ({
    page,
    browserName,
  }) => {
    await openDashboard(page);
    // Every refresh rebuilds the table, so widen it from the stylesheet.
    await page.addStyleTag({
      content: 'table[data-table-id="kbd"] { width: 3000px; }',
    });
    const header = page.locator(
      'table[data-table-id="kbd"] th:nth-child(2) button',
    );
    await header.focus();
    const wrap = page.locator("#kbd-fixture .table-wrap");
    await wrap.evaluate((el) => (el.scrollLeft = 900));
    await refresh(page);
    expect(await wrap.evaluate((el) => el.scrollLeft)).toBe(900);
    expect(await hasFocus(header)).toBe(true);

    // Firefox also lets the scroll area itself take focus.
    if (browserName !== "firefox") return;
    await wrap.evaluate((el) => (el.scrollLeft = 0));
    await wrap.focus();
    expect(await hasFocus(wrap)).toBe(true);
    await refresh(page);
    expect(await hasFocus(wrap)).toBe(true);
  });

  test("a button used with the mouse does not gain a focus ring", async ({
    page,
  }) => {
    await openDashboard(page);
    const copy = page.locator('.copy-key[data-copy="10.9.0.3"]');
    await copy.click();
    await copy.evaluate((el) => (el as HTMLElement).focus());
    const ring = () => copy.evaluate((el) => el.matches(":focus-visible"));
    expect(await ring()).toBe(false);
    await refresh(page);
    expect(await hasFocus(copy)).toBe(true);
    expect(await ring()).toBe(false);
  });

  for (const [name, selector, url] of [
    ["an upload limit", '[data-bw-cap="500000"]', "bandwidth-limit"],
    ["the telemetry", '[data-telemetry-choice="true"]', "telemetry"],
  ]) {
    test(`${name} button keeps focus after it saves`, async ({ page }) => {
      let held = Promise.resolve();
      await page.route(`**/v1/config/${url}`, async (route) => {
        await held;
        await route.fulfill({ json: {} });
      });
      await openDashboard(page);
      const button = page.locator(`#kbd-fixture ${selector}`);
      const save = async (whileSaving: () => Promise<void>) => {
        let finish: () => void = () => {};
        held = new Promise((resolve) => (finish = resolve));
        await button.focus();
        const swapped = markMain(page);
        await swapped.ready;
        const request = page.waitForRequest(`**/v1/config/${url}`);
        await page.keyboard.press("Enter");
        await request;
        await whileSaving();
        finish();
        await swapped.gone();
        await expect(button).toBeEnabled();
        await frames(page);
      };
      await save(() => frames(page));
      await expect(button).toBeFocused();

      // A reader who has moved on is not called back.
      const link = page.locator('a[href="/peer/10.9.0.1:31337"]');
      await save(() => link.focus());
      expect(await hasFocus(link)).toBe(true);
    });
  }
});

test.describe("selected text across a refresh", () => {
  test("selected text survives, and updates resume once it is cleared", async ({
    page,
  }) => {
    await openDashboard(page);
    const text = await selectText(page, 'a[href="/peer/10.9.0.2:31337"]');
    expect(text).toBe("10.9.0.2:31337");
    // Present and empty before it is needed, so that its text is announced.
    await expect(page.locator("#refresh-paused[role=status]")).toBeEmpty();
    await page.evaluate(() => {
      document.querySelector(".uptime")!.textContent = "old";
    });
    await requestRefresh(page);
    await expect(pausedNotice(page)).toBeVisible();
    expect(await page.evaluate(() => getSelection()!.toString())).toBe(text);
    // The header is outside the main area and still updates.
    await expect(page.locator(".uptime")).not.toHaveText("old");

    await page.evaluate(() => getSelection()!.removeAllRanges());
    await frames(page);
    expect(await pausedNotice(page).count()).toBe(0);
    await refresh(page);
    expect(await pausedNotice(page).count()).toBe(0);
  });

  test("a selection that is not on screen in the main area does not stop updates", async ({
    page,
  }) => {
    await openDashboard(page);
    // Outside the main area.
    expect(await selectText(page, ".header-title")).not.toBe("");
    await refresh(page);
    // Only a line break, as after a double click on blank space in Chromium.
    await page.evaluate(() => {
      const blank = document.querySelector("#kbd-fixture h2")!;
      blank.innerHTML = '<span style="white-space: pre">\n</span>';
    });
    expect((await selectText(page, "#kbd-fixture h2")).trim()).toBe("");
    await refresh(page);
    // In a section that is then closed from the keyboard.
    const summary = page.locator("#kbd-details > summary");
    await summary.focus();
    await page.keyboard.press("Enter");
    expect(await selectText(page, "#kbd-inside")).toBe("Inside text");
    await page.keyboard.press("Enter");
    await expect(page.locator("#kbd-inside")).toBeHidden();
    await refresh(page);
    // In a panel that is then hidden by switching tabs.
    await selectText(page, 'a[href="/peer/10.9.0.2:31337"]');
    await page.evaluate(() =>
      (document.querySelector("#dash-tab-diagnostics") as HTMLElement).click(),
    );
    await expect(page.locator("#dash-panel-apps")).toBeHidden();
    await refresh(page);
    await expect(pausedNotice(page)).toBeHidden();
  });

  test("a setting the reader changes shows even with text selected", async ({
    page,
  }) => {
    await page.route("**/v1/config/bandwidth-limit", (route) =>
      route.fulfill({ json: {} }),
    );
    await openDashboard(page);
    await selectText(page, "#kbd-fixture h2");
    const swapped = markMain(page);
    await swapped.ready;
    await page.evaluate(() =>
      (document.querySelector("[data-bw-cap]") as HTMLElement).click(),
    );
    await swapped.gone();
  });

  test("a selection that only reaches the edge of the main area does not stop updates", async ({
    page,
  }) => {
    await openDashboard(page);
    const selected = await page.evaluate(() => {
      const range = document.createRange();
      range.setStart(document.querySelector("header")!, 0);
      const first = document.createElement("p");
      first.textContent = "First text in the main area";
      document.querySelector("main")!.prepend(first);
      range.setEnd(first.firstChild!, 0);
      const sel = window.getSelection()!;
      sel.removeAllRanges();
      sel.addRange(range);
      return sel.toString().trim();
    });
    expect(selected).not.toBe("");
    await refresh(page);
    await expect(pausedNotice(page)).toHaveCount(0);
  });

  test("a triple click beside the tabs does not stop updates", async ({
    page,
  }) => {
    await openDashboard(page);
    const tab = page.locator("#dash-tab-diagnostics");
    await tab.click();
    // Chromium and WebKit select from the tab's label to the first text of the
    // open panel, across the hidden Apps panel. Firefox selects nothing.
    const bar = (await tab.locator("..").boundingBox())!;
    await page.mouse.click(bar.x + bar.width - 5, bar.y + bar.height / 2, {
      clickCount: 3,
    });
    await refresh(page);
    await expect(pausedNotice(page)).toHaveCount(0);
  });

  test("Escape clears a selection of the whole page", async ({ page }) => {
    await openDashboard(page);
    expect(await selectText(page, "body")).not.toBe("");
    await requestRefresh(page);
    await expect(pausedNotice(page)).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(pausedNotice(page)).toHaveCount(0);
    await refresh(page);
  });
});

test.describe("sorting a table from the keyboard", () => {
  test("headers take Tab, Enter and Space, and report the order", async ({
    page,
  }) => {
    await openDashboard(page);
    const table = page.locator('table[data-table-id="kbd"]');
    const address = table.getByRole("button", { name: "Address" });
    const connected = table.getByRole("button", { name: "Connected" });
    const header = table.locator("th").nth(1);
    const order = () =>
      table
        .locator("tbody td:nth-child(2)")
        .evaluateAll((cells) => cells.map((c) => c.textContent));

    // Before any use: a visible mark on every header, and no order claimed.
    for (const button of [address, connected]) {
      const mark = await button.evaluate((el) => {
        const s = getComputedStyle(el, "::after");
        return { content: s.content, opacity: Number(s.opacity) };
      });
      expect(mark.content).toContain("↕");
      expect(mark.opacity).toBeGreaterThan(0.5);
      expect((await button.boundingBox())!.height).toBeGreaterThanOrEqual(24);
    }
    await expect(table.locator("th[aria-sort]")).toHaveCount(0);

    await address.focus();
    await page.keyboard.press("Tab");
    await expect(connected).toBeFocused();
    await page.keyboard.press("Enter");
    await expect(header).toHaveAttribute("aria-sort", "ascending");
    expect(await order()).toEqual(["1s", "2s", "4s"]);
    await page.keyboard.press("Space");
    await expect(header).toHaveAttribute("aria-sort", "descending");
    expect(await order()).toEqual(["4s", "2s", "1s"]);
    await expect(connected).toBeFocused();

    await refresh(page);
    await expect(header).toHaveAttribute("aria-sort", "descending");
    expect(await order()).toEqual(["4s", "2s", "1s"]);
    expect(await hasFocus(connected)).toBe(true);

    // Only the column in use reports an order.
    await page.keyboard.press("Shift+Tab");
    await page.keyboard.press("Enter");
    expect(
      await table
        .locator("th")
        .evaluateAll((ths) => ths.map((th) => th.getAttribute("aria-sort"))),
    ).toEqual(["ascending", null]);
  });

  test("a mouse click anywhere in the header cell still sorts", async ({
    page,
  }) => {
    await openDashboard(page);
    const header = page.locator('table[data-table-id="kbd"] th').nth(1);
    await header.click({ position: { x: 2, y: 2 } });
    await expect(header).toHaveAttribute("aria-sort", "ascending");
  });
});

test.describe("dialogs", () => {
  for (const dialog of [
    {
      name: "import",
      opener: ".import-open-btn",
      modal: "#import-modal",
      first: "#import-file",
      last: "#import-submit",
      cancel: "#import-cancel",
      stops: 6,
    },
    {
      name: "custom upload limit",
      opener: "#kbd-fixture .bw-custom-open-btn",
      modal: "#bw-custom-modal",
      first: "#bw-custom-value",
      last: "#bw-custom-submit",
      cancel: "#bw-custom-cancel",
      stops: 4,
    },
  ]) {
    test(`the ${dialog.name} dialog keeps Tab inside and hands focus back`, async ({
      page,
    }) => {
      await openDashboard(page);
      const opener = page.locator(dialog.opener);
      const modal = page.locator(dialog.modal);
      const inside = () =>
        page.evaluate(
          (m) => document.querySelector(m)!.contains(document.activeElement),
          dialog.modal,
        );

      await opener.focus();
      await page.keyboard.press("Enter");
      await expect(page.locator(dialog.first)).toBeFocused();

      for (const key of ["Tab", "Shift+Tab"]) {
        for (let i = 0; i < dialog.stops * 2 + 1; i++) {
          await page.keyboard.press(key);
          expect(await inside(), `${key} press ${i + 1} left the dialog`).toBe(
            true,
          );
        }
      }
      await page.locator(dialog.last).focus();
      await page.keyboard.press("Tab");
      await expect(page.locator(dialog.first)).toBeFocused();
      await page.keyboard.press("Shift+Tab");
      await expect(page.locator(dialog.last)).toBeFocused();

      // The last button is disabled while a request runs.
      const last = page.locator(dialog.last);
      await last.evaluate((el) => ((el as HTMLButtonElement).disabled = true));
      await page.locator(dialog.cancel).focus();
      await page.keyboard.press("Tab");
      await expect(page.locator(dialog.first)).toBeFocused();
      await last.evaluate((el) => ((el as HTMLButtonElement).disabled = false));

      // Safari on macOS passes over buttons and checkboxes. The browsers here
      // do not, so make them.
      await modal
        .locator("button, input[type=checkbox]")
        .evaluateAll((els) =>
          els.forEach((el) => el.setAttribute("tabindex", "-1")),
        );
      for (let i = 0; i < dialog.stops; i++) {
        await page.keyboard.press("Tab");
        expect(await inside(), `press ${i + 1} left the dialog`).toBe(true);
      }

      // Focus on nothing, as after a click on the dialog's own text.
      await page.evaluate(() =>
        (document.activeElement as HTMLElement).blur(),
      );
      await page.keyboard.press("Tab");
      await expect(page.locator(dialog.first)).toBeFocused();

      // The refresh replaces the button behind the open dialog.
      await refresh(page);
      await expect(page.locator(dialog.first)).toBeFocused();
      await page.keyboard.press("Escape");
      await expect(modal).toBeHidden();
      await expect(opener).toBeFocused();

      // Same by mouse, which does not focus a clicked button in every engine.
      await opener.click();
      await expect(modal).toBeVisible();
      await refresh(page);
      await page.locator(dialog.cancel).click();
      await expect(modal).toBeHidden();
      await expect(opener).toBeFocused();
    });
  }

  test("a saved custom limit hands focus back to the opener", async ({
    page,
  }) => {
    let limit = 0;
    await page.route("**/v1/config/bandwidth-limit", async (route) => {
      limit = route.request().postDataJSON().upload_cap_bytes_per_sec;
      await route.fulfill({ json: {} });
    });
    await openDashboard(page, () => limit);
    const opener = page.locator("#kbd-fixture .bw-custom-open-btn");
    await opener.focus();
    await page.keyboard.press("Enter");
    await page.locator("#bw-custom-value").fill("2");
    await page.keyboard.press("Enter");
    // The refresh shows the button as the one in use, and focus is still on it.
    await expect(opener).toHaveClass(/bw-preset-active/);
    expect(await hasFocus(opener)).toBe(true);
  });

  test("a refused save gives focus back to the button in the dialog", async ({
    page,
  }) => {
    await page.route("**/v1/config/bandwidth-limit", (route) =>
      route.fulfill({ status: 500, body: "Refused" }),
    );
    await page.route("**/v1/import", (route) =>
      route.fulfill({ status: 500, body: "Refused" }),
    );
    await openDashboard(page);
    await page.locator("#kbd-fixture .bw-custom-open-btn").click();
    await page.locator("#bw-custom-value").fill("2");
    await page.locator("#bw-custom-submit").focus();
    await page.keyboard.press("Enter");
    await expect(page.locator("#bw-custom-status")).toHaveText("Refused");
    await expect(page.locator("#bw-custom-submit")).toBeFocused();
    await page.keyboard.press("Escape");

    await page.locator(".import-open-btn").click();
    await page.locator("#import-file").setInputFiles({
      name: "a.fnsx",
      mimeType: "application/octet-stream",
      buffer: Buffer.from("x"),
    });
    await page.locator("#import-key").fill("k");
    await page.locator("#import-submit").focus();
    await page.keyboard.press("Enter");
    await expect(page.locator("#import-status")).toHaveText("Refused");
    await expect(page.locator("#import-submit")).toBeFocused();
  });

  test("an import that ends after its dialog was closed does not take focus", async ({
    page,
  }) => {
    let finish: () => void = () => {};
    const held = new Promise<void>((resolve) => (finish = resolve));
    await page.route("**/v1/import", async (route) => {
      await held;
      await route.fulfill({ json: { imported: 1, skipped: [] } });
    });
    await openDashboard(page);
    await page.locator(".import-open-btn").click();
    await page.locator("#import-file").setInputFiles({
      name: "a.fnsx",
      mimeType: "application/octet-stream",
      buffer: Buffer.from("x"),
    });
    await page.locator("#import-key").fill("k");
    await page.locator("#import-submit").click();
    await page.keyboard.press("Escape");
    const link = page.locator('a[href="/peer/10.9.0.1:31337"]');
    await link.focus();
    finish();
    await expect(page.getByText("Imported 1 secret")).toBeVisible();
    await expect(link).toBeFocused();
  });
});
