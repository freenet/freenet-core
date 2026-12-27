import { test, expect, type Page } from "@playwright/test";

// The "Move to my peer" confirmation page, `/hosted/import`: what it tells the
// user after the import. The import itself is stubbed (except in the last test),
// because the node pulls only from the public hosting node. What the node does
// with a bundle is covered by the `secret_export` unit tests.

const shellUrl = process.env.FREENET_SHELL_URL;

test.skip(
  !shellUrl,
  "FREENET_SHELL_URL is not set — run via `cargo test --test playwright_shell`",
);

async function importWith(
  page: Page,
  status: number,
  body: string,
): Promise<void> {
  await page.route("**/v1/hosted/pull-import", (route) =>
    route.fulfill({ status, body }),
  );
  const url = new URL("/hosted/import", shellUrl!);
  url.searchParams.set("source", "https://web.freenet.org");
  url.searchParams.set("pt", "abc123");
  await page.goto(url.href);
  await page.locator("#import-btn").click();
}

test.describe("hosted import page", () => {
  test("says what was kept and to check before dropping the access key", async ({
    page,
  }) => {
    await importWith(
      page,
      200,
      JSON.stringify({
        imported: 5,
        skipped: [
          ["d", "a"],
          ["d", "b"],
        ],
      }),
    );
    const status = page.locator("#status");
    await expect(status).toContainText("Imported 5 items.");
    await expect(status).toContainText(
      "2 items were already on this peer, so this peer's version was kept.",
    );
    await expect(status).toContainText("reload it");
    await expect(status).toContainText("Keep your access key until");
    await expect(page.locator("#import-btn")).toBeDisabled();
  });

  test("asks for the check when nothing was kept, too", async ({ page }) => {
    await importWith(page, 200, JSON.stringify({ imported: 1, skipped: [] }));
    const status = page.locator("#status");
    await expect(status).toContainText("Imported 1 item.");
    await expect(status).not.toContainText("already on this peer");
    await expect(status).toContainText("Keep your access key until");
  });

  test("a failed import shows the reason and can be retried", async ({
    page,
  }) => {
    await importWith(page, 503, "node is busy; retry the import shortly");
    const status = page.locator("#status");
    await expect(status).toHaveText("node is busy; retry the import shortly");
    await expect(page.locator("#import-btn")).toBeEnabled();
  });

  // Not stubbed: the node answers. It checks the source only after the origin
  // and content type, so this reason means the page's own request passed both.
  // The source is not a hosting node, so nothing is fetched.
  test("the page's own request passes the node's request checks", async ({
    page,
  }) => {
    const url = new URL("/hosted/import", shellUrl!);
    url.searchParams.set("source", "https://example.com");
    url.searchParams.set("pt", "abc123");
    await page.goto(url.href);
    await page.locator("#import-btn").click();
    await expect(page.locator("#status")).toHaveText(
      "migration source is not an allowed origin",
    );
  });
});
