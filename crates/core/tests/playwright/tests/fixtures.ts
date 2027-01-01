import { test as base, expect } from "@playwright/test";

// `test` for specs that open the node's own pages (the home page, /routing,
// /peer/...). It is Playwright's `test`, except that a test fails if any of its
// pages asked api.github.com for anything.
//
// The home page looks up the latest release there when localStorage has no
// recent answer, and GitHub allows 60 such calls an hour per address, so one run
// of this suite could use up the allowance of the machine it runs on.
// playwright.config.ts stores an answer in advance; this catches a test that
// gets past it (clears storage, moves the clock 12 hours on, and so on).
//
// It listens rather than using a route, because a route turns off the browser's
// HTTP cache. It sees only the test's own `context`, and only in specs that
// import `test` from here, so a new spec that opens the home page must do that.
export * from "@playwright/test";

export const test = base.extend({
  context: async ({ context }, use) => {
    const calls: string[] = [];
    context.on("request", (request) => {
      if (new URL(request.url()).hostname === "api.github.com")
        calls.push(request.url());
    });
    await use(context);
    expect(
      calls,
      "a page called the GitHub API, which is rate-limited per machine; " +
        "keep the 'freenet-update-check' entry from playwright.config.ts readable",
    ).toEqual([]);
  },
});
