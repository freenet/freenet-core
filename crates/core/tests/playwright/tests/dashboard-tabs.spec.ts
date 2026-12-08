import { test, expect, type Page } from "@playwright/test";

// Browser tests for the top-level Apps / Diagnostics tabs on `/`
// (`home_page/assets/home.html`, `style.css`, `dashboard.js`).

const shellUrl = process.env.FREENET_SHELL_URL;
const origin = shellUrl ? new URL(shellUrl).origin : undefined;

test.skip(
  !shellUrl,
  "FREENET_SHELL_URL is not set — run via `cargo test --test playwright_shell`",
);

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

test.describe("dashboard top-level tabs", () => {
  test("defaults to Apps with River Chat visible and Diagnostics hidden", async ({
    page,
  }) => {
    await page.goto(`${origin}/`, { waitUntil: "domcontentloaded" });

    await expect(page.locator("#dash-tab-apps")).toHaveAttribute(
      "aria-selected",
      "true",
    );
    await expect(page.locator("#dash-tab-diagnostics")).toHaveAttribute(
      "aria-selected",
      "false",
    );
    await expect(page.locator("#dash-panel-apps")).toBeVisible();
    await expect(
      page.locator("#dash-panel-apps").getByRole("link", { name: "River Chat" }),
    ).toBeVisible();
    await expect(page.locator("#dash-panel-diagnostics")).toBeHidden();
  });

  test("switching to Diagnostics updates hash, survives 5s refresh (DOM hidden + ARIA), and Back/Forward work", async ({
    page,
  }) => {
    await page.goto(`${origin}/`, { waitUntil: "domcontentloaded" });
    // Clicking the already-active Apps tab on `/` must not push a redundant `#apps` entry.
    await page.locator("#dash-tab-apps").click();
    await expect(page).toHaveURL(`${origin}/`);

    await page.locator("#dash-tab-diagnostics").click();
    await expect(page).toHaveURL(`${origin}/#diagnostics`);
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
    await expect(page.locator("#dash-panel-apps")).toBeHidden();

    await nextSwap(page);
    // Assert DOM `hidden` and ARIA attributes directly so this proves
    // `restoreDashboardTab()` ran after `<main>` innerHTML swap (not just CSS).
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
    await expect(page.locator("#dash-panel-diagnostics")).not.toHaveAttribute(
      "hidden",
      "",
    );
    await expect(page.locator("#dash-panel-apps")).toBeHidden();
    await expect(page.locator("#dash-panel-apps")).toHaveAttribute(
      "hidden",
      "",
    );
    await expect(page.locator("#dash-tab-diagnostics")).toHaveAttribute(
      "aria-selected",
      "true",
    );
    await expect(page.locator("#dash-tab-diagnostics")).toHaveAttribute(
      "tabindex",
      "0",
    );
    await expect(page.locator("#dash-tab-apps")).toHaveAttribute(
      "aria-selected",
      "false",
    );
    await expect(page.locator("#dash-tab-apps")).toHaveAttribute(
      "tabindex",
      "-1",
    );

    await page.goBack();
    await expect(page.locator("#dash-panel-apps")).toBeVisible();
    await expect(page.locator("#dash-panel-diagnostics")).toBeHidden();

    await page.goForward();
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
    await expect(page.locator("#dash-panel-apps")).toBeHidden();

    await page.locator("#dash-tab-apps").click();
    await expect(page).toHaveURL(`${origin}/#apps`);
    await expect(page.locator("#dash-panel-apps")).toBeVisible();
    await expect(page.locator("#dash-panel-diagnostics")).toBeHidden();
  });

  test("keyboard ArrowLeft/ArrowRight/Home/End switch tabs with roving tabindex", async ({
    page,
  }) => {
    await page.goto(`${origin}/`, { waitUntil: "domcontentloaded" });
    const appsTab = page.locator("#dash-tab-apps");
    const diagTab = page.locator("#dash-tab-diagnostics");

    await appsTab.focus();
    await page.keyboard.press("ArrowRight");
    await expect(diagTab).toBeFocused();
    await expect(diagTab).toHaveAttribute("aria-selected", "true");
    await expect(diagTab).toHaveAttribute("tabindex", "0");
    await expect(appsTab).toHaveAttribute("tabindex", "-1");
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();

    await page.keyboard.press("ArrowLeft");
    await expect(appsTab).toBeFocused();
    await expect(appsTab).toHaveAttribute("aria-selected", "true");
    await expect(page.locator("#dash-panel-apps")).toBeVisible();

    await page.keyboard.press("End");
    await expect(diagTab).toBeFocused();
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();

    await page.keyboard.press("Home");
    await expect(appsTab).toBeFocused();
    await expect(page.locator("#dash-panel-apps")).toBeVisible();
  });

  test("deep-linking to /#diagnostics opens Diagnostics directly and persists across subpage return", async ({
    page,
  }) => {
    await page.goto(`${origin}/#diagnostics`, {
      waitUntil: "domcontentloaded",
    });
    await expect(page.locator("#dash-tab-diagnostics")).toHaveAttribute(
      "aria-selected",
      "true",
    );
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
    await expect(page.locator("#dash-panel-apps")).toBeHidden();

    await page.goto(`${origin}/`, { waitUntil: "domcontentloaded" });
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
    await expect(page.locator("#dash-panel-apps")).toBeHidden();

    // Switching to Apps and hitting Back must return to the `/` entry stamped
    // with Diagnostics rather than getting clobbered to Apps by `hashchange`.
    await page.locator("#dash-tab-apps").click();
    await expect(page).toHaveURL(`${origin}/#apps`);
    await expect(page.locator("#dash-panel-apps")).toBeVisible();

    await page.goBack();
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
    await expect(page.locator("#dash-panel-apps")).toBeHidden();
  });

  test("tab switching works both ways when sessionStorage throws", async ({
    page,
  }) => {
    await page.addInitScript(() => {
      Object.defineProperty(window, "sessionStorage", {
        get() {
          throw new DOMException("blocked", "SecurityError");
        },
      });
    });
    await page.goto(`${origin}/`, { waitUntil: "domcontentloaded" });
    await expect(page.locator("#dash-panel-apps")).toBeVisible();

    await page.locator("#dash-tab-diagnostics").click();
    await expect(page.locator("#dash-panel-diagnostics")).toBeVisible();
    await expect(page.locator("#dash-panel-apps")).toBeHidden();

    await page.locator("#dash-tab-apps").click();
    await expect(page.locator("#dash-panel-apps")).toBeVisible();
    await expect(page.locator("#dash-panel-diagnostics")).toBeHidden();
  });
});
