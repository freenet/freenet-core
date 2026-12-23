import { test, expect } from "@playwright/test";

// What the dashboard shows when the node has no peers after its first minute
// (`trouble_help_html` in `home_page/cards.rs`, `.connect-help` in
// `home_page/assets/style.css`).
//
// The harness node is a lone gateway, so it really is in this state once it
// has been up for a minute: nothing here is injected. It makes no connection
// attempts of its own, so the "normal" check below only guards the banner and
// fixed text; the Rust tests check the page for each number of failures. Only a browser can see that both tabs
// render it, that the step numbers are inside the banner (the stylesheet
// resets list padding to 0), and that it fits on a phone.

const shellUrl = process.env.FREENET_SHELL_URL;
const dashboardUrl = shellUrl ? new URL("/", shellUrl).toString() : undefined;

test.skip(
  !shellUrl,
  "FREENET_SHELL_URL is not set; run via `cargo test --test playwright_shell`",
);

for (const width of [1440, 390, 320]) {
  test(`a node that cannot connect gives the same steps on both tabs (${width}px)`, async ({
    page,
  }) => {
    // The banner appears when the node has been up for 60 s.
    test.setTimeout(150_000);
    await page.setViewportSize({ width, height: 900 });
    await page.goto(dashboardUrl!, { waitUntil: "domcontentloaded" });

    const appsHelp = page.locator("#dash-panel-apps .connect-help");
    const diagHelp = page.locator("#dash-panel-diagnostics .connect-help");
    await expect(appsHelp).toBeVisible({ timeout: 90_000 });

    const readHelp = (panel: string) =>
      page.evaluate((sel) => {
        const help = document.querySelector(`${sel} .connect-help`)!;
        const banner = help.closest(".health-banner")!.getBoundingClientRect();
        const list = help.querySelector("ol")!;
        const item = list.querySelector("li")!.getBoundingClientRect();
        return {
          text: help.textContent!.replace(/\s+/g, " ").trim(),
          markerRoom: item.left - list.getBoundingClientRect().left,
          listStyle: getComputedStyle(list).listStyleType,
          widthShare: help.getBoundingClientRect().width / banner.width,
          inside: item.left > banner.left && item.right <= banner.right,
          panelText: document.querySelector(sel)!.textContent!,
          scrollWidth: document.documentElement.scrollWidth,
          clientWidth: document.documentElement.clientWidth,
        };
      }, panel);

    const apps = await readHelp("#dash-panel-apps");
    await page.locator("#dash-tab-diagnostics").click();
    await expect(diagHelp).toBeVisible();
    const diag = await readHelp("#dash-panel-diagnostics");

    expect(apps.text).toMatch(/^Unable to connect to Freenet\..*UDP port \d+/);
    expect(diag.text).toBe(apps.text);
    for (const seen of [apps, diag]) {
      expect(seen.listStyle).toBe("decimal");
      expect(seen.markerRoom, "room for the step numbers").toBeGreaterThan(14);
      expect(seen.inside, "steps stay inside the banner").toBe(true);
      expect(
        seen.widthShare,
        "the text is not squeezed beside the View diagnostics link",
      ).toBeGreaterThan(0.7);
      expect(seen.scrollWidth).toBeLessThanOrEqual(seen.clientWidth);
      expect(seen.panelText).not.toMatch(/(are|is) normal|\(normal\)/);
    }
  });
}
