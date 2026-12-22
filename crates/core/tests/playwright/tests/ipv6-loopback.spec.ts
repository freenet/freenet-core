import { test, expect } from "@playwright/test";

// `freenet open` uses `[::1]` when another process holds 127.0.0.1 (#6872).
// Browsers reject a bracketed IPv6 CSP source, so the node sends `'self'`, which
// Chromium and Firefox match in the sandboxed iframe and WebKit does not.
const shellUrl = process.env.FREENET_SHELL_URL;

test("@ipv6-loopback the sandboxed app can fetch its own files", async ({
  page,
  browserName,
}) => {
  await page.goto(shellUrl!);
  await expect(page.frameLocator("#app").locator("#title")).toHaveText(
    "Freenet shell fixture",
  );
  const frame = await (await page.locator("#app").elementHandle())!.contentFrame();
  const result = await frame!.evaluate(() =>
    fetch("page2.html").then(
      (response) => String(response.status),
      () => "blocked",
    ),
  );
  // The WebKit value records a known limitation, not a requirement.
  expect(result).toBe(browserName === "webkit" ? "blocked" : "200");
});
