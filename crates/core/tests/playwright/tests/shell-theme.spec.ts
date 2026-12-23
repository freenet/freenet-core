import { test, expect, type Browser, type Page } from "@playwright/test";

// The shell page's background (freenet/river#1118). iOS Safari paints the areas
// outside the app frame (toolbars, safe areas, overscroll) from the top-level
// page, so the shell follows the system theme. Behind the app frame itself it
// stays white: the fixture declares no background and no color-scheme, like any
// app that relies on the browser default, and its black text must stay
// readable.

const shellUrl = process.env.FREENET_SHELL_URL;

test.beforeAll(() => {
  if (!shellUrl) {
    throw new Error(
      "FREENET_SHELL_URL is not set. These tests are normally driven by the " +
        "Rust harness (crates/core/tests/playwright_shell.rs).",
    );
  }
});

// The colour the browser actually painted at one point of the viewport. The
// PNG is decoded on a blank page, which has no CSP to get in the way.
async function paintedColour(
  browser: Browser,
  page: Page,
  x: number,
  y: number,
): Promise<number[]> {
  const png = await page.screenshot({ clip: { x, y, width: 1, height: 1 } });
  const decoder = await browser.newPage();
  try {
    return await decoder.evaluate(async (base64) => {
      const img = new Image();
      img.src = `data:image/png;base64,${base64}`;
      await img.decode();
      const canvas = document.createElement("canvas");
      canvas.width = canvas.height = 1;
      const ctx = canvas.getContext("2d")!;
      ctx.drawImage(img, 0, 0);
      return Array.from(ctx.getImageData(0, 0, 1, 1).data.slice(0, 3));
    }, png.toString("base64"));
  } finally {
    await decoder.close();
  }
}

for (const { scheme, outside } of [
  { scheme: "dark" as const, outside: [10, 10, 11] },
  { scheme: "light" as const, outside: [255, 255, 255] },
]) {
  test.describe(`${scheme} mode`, () => {
    test.use({ colorScheme: scheme });

    test("shell follows the theme and the app frame stays white", async ({
      browser,
      page,
    }) => {
      await page.goto(shellUrl!);
      await expect(page.frameLocator("#app").locator("#title")).toBeVisible();
      const { width, height } = page.viewportSize()!;
      // Bottom edge, clear of the fixture's content and any scrollbar.
      const x = width - 40;
      const y = height - 4;

      expect(await paintedColour(browser, page, x, y)).toEqual([255, 255, 255]);

      // Uncover the shell's own background, which is what shows around the
      // frame.
      await page.locator("#app").evaluate((el) => {
        (el as HTMLElement).style.visibility = "hidden";
      });
      expect(await paintedColour(browser, page, x, y)).toEqual(outside);
    });
  });
}
