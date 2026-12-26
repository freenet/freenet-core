import { test, expect, type Page, type Request } from "@playwright/test";

// The shell's permission routes and the hosted user's token.
//
// A hosted node requires the user's token on `/permission/pending`,
// `/permission/{nonce}/respond` and the permission WebSocket, and shows each
// user only their own prompts. The shell sends the token as the
// `X-Freenet-User-Token` header on the two fetches and as `?userToken=` on the
// socket (a browser cannot set a header on a WebSocket handshake), and only
// from a page served over https. On a node that is not hosted it sends no
// token at all.
//
// Tests tagged @hosted run only in the hosted pass of the Rust harness
// (crates/core/tests/playwright_shell.rs), which restarts the published node
// in hosted mode behind a small TLS proxy and runs
// `npx playwright test --grep @hosted`. The untagged test runs in the ordinary
// pass, which uses `--grep-invert @hosted`.
//
// Why a browser test: the Rust tests prove what the node does with a request,
// and the Node unit tests prove what the extracted helpers build. Neither
// shows that the shell, running in a real engine behind TLS, actually sends
// the token on each of the three channels, or that the sandboxed app never
// receives it.

const shellUrl = process.env.FREENET_SHELL_URL;

const TOKEN_HEADER = "x-freenet-user-token";

test.beforeAll(() => {
  if (!shellUrl) {
    throw new Error(
      "FREENET_SHELL_URL is not set. These tests are normally driven by the " +
        "Rust harness (crates/core/tests/playwright_shell.rs).",
    );
  }
});

// Records the shell's own permission traffic: every /permission/pending
// request with its headers and status, and every permission socket URL.
function recordPermissionTraffic(page: Page) {
  const pending: { headers: Record<string, string>; status: number | null }[] = [];
  const sockets: string[] = [];
  page.on("requestfinished", async (req: Request) => {
    if (!new URL(req.url()).pathname.endsWith("/permission/pending")) return;
    if (req.frame() !== page.mainFrame()) return;
    const resp = await req.response();
    pending.push({ headers: await req.allHeaders(), status: resp ? resp.status() : null });
  });
  page.on("websocket", (ws) => {
    if (ws.url().includes("/permission/events/ws")) sockets.push(ws.url());
  });
  return { pending, sockets };
}

test("@hosted the shell sends its user token on the permission fetch and socket", async ({
  page,
}) => {
  const traffic = recordPermissionTraffic(page);
  await page.goto(shellUrl!);

  await expect.poll(() => traffic.pending.length).toBeGreaterThan(0);
  await expect.poll(() => traffic.sockets.length).toBeGreaterThan(0);

  const first = traffic.pending[0];
  const token = first.headers[TOKEN_HEADER];
  expect(token, "the pending fetch must carry the user token").toBeTruthy();
  expect(first.status, "the node must accept the tokened pending fetch").toBe(200);

  const socket = new URL(traffic.sockets[0]);
  expect(socket.protocol).toBe("wss:");
  expect(
    socket.searchParams.get("userToken"),
    "the permission socket must carry the same token",
  ).toBe(token);

  // Non-vacuity: the same fetch WITHOUT the header is refused, so the 200
  // above is the token at work and not a node that ignores it.
  const bare = await page.evaluate(async () => (await fetch("/permission/pending")).status);
  expect(bare, "a hosted node must refuse the pending fetch without a token").toBe(403);
});

test("@hosted an answer carries the user token (an unknown prompt is 404, not 403)", async ({
  page,
}) => {
  // Stand in for the node's permission socket so a prompt card can be shown
  // without running a delegate. Only the socket is replaced; the answer POST
  // goes to the real node, which answers 404 for a nonce it does not hold
  // when the token is accepted, and 403 when it is missing.
  let push: ((frame: string) => void) | null = null;
  await page.routeWebSocket(/\/permission\/events\/ws/, (ws) => {
    push = (frame) => ws.send(frame);
  });
  const traffic = recordPermissionTraffic(page);
  await page.goto(shellUrl!);
  await expect.poll(() => push !== null).toBe(true);
  // Let the reconcile that runs when the socket opens finish first, so it
  // cannot hide the card shown below.
  await expect.poll(() => traffic.pending.length).toBeGreaterThan(0);

  const nonce = "0".repeat(32);
  push!(
    JSON.stringify({
      event: "prompt_added",
      data: {
        nonce,
        author: "delegate",
        message: "Playwright test prompt",
        labels: ["Allow", "Deny"],
        delegate_key: "test-delegate-key",
        caller: { kind: "none", hash: null },
        remaining_secs: 24,
      },
    }),
  );

  const button = page.locator("#__freenet_perm_overlay button", { hasText: "Allow" }).first();
  await expect(button).toBeVisible();
  await expect(
    page.locator("#__freenet_perm_overlay .fn-timer").first(),
    "card countdown must start from server-supplied remaining_secs, not 60s",
  ).toHaveText(/Auto-deny in [12]\ds/);
  const [answer] = await Promise.all([
    page.waitForRequest((r) => r.url().endsWith(`/permission/${nonce}/respond`)),
    button.click(),
  ]);
  const headers = await answer.allHeaders();
  const token = traffic.pending[0].headers[TOKEN_HEADER];
  expect(token, "the shell must have a user token on this hosted node").toBeTruthy();
  expect(headers[TOKEN_HEADER], "the answer must carry the user token").toBe(token);
  const resp = await answer.response();
  expect(resp?.status(), "the node accepted the token and does not hold the nonce").toBe(404);

  // Non-vacuity: the same answer without the token is refused, so the 404
  // above is the token at work.
  const bare = await page.evaluate(
    async (n) =>
      (
        await fetch(`/permission/${n}/respond`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ index: 0 }),
        })
      ).status,
    nonce,
  );
  expect(bare, "a hosted node must refuse an answer without a token").toBe(403);
});

test("@hosted a shell refused its permission socket slows its retries and keeps polling", async ({
  page,
}) => {
  // A hosted node at its subscriber limit refuses every extra tab for as long
  // as the tab is open. The page's clock is driven by hand, so this covers 25
  // minutes of retries in a few seconds, or under a minute in Firefox on a
  // busy machine.
  test.setTimeout(180_000);
  await page.clock.install();
  let attempts = 0;
  await page.routeWebSocket(/\/permission\/events\/ws/, (ws) => {
    attempts++;
    ws.close();
  });
  let polls = 0;
  await page.route("**/permission/pending", (route) => {
    polls++;
    return route.fulfill({ json: [] });
  });
  await page.goto(shellUrl!);
  await expect.poll(() => attempts).toBeGreaterThan(0);

  const minutes = async (n: number) => {
    for (let i = 0; i < n * 6; i++) {
      await page.clock.runFor(10_000);
      // Real time for the refused socket's close event to reach the page.
      await new Promise((r) => setTimeout(r, 25));
    }
  };
  await minutes(10);
  expect(attempts, "the first retries keep the short schedule").toBeGreaterThanOrEqual(8);

  const attemptsBefore = attempts;
  const pollsBefore = polls;
  await minutes(15);
  const late = attempts - attemptsBefore;
  // One in five minutes, give or take 20%. At the old 30 s ceiling: about 30.
  expect(late, "a shell that is still refused must keep trying").toBeGreaterThanOrEqual(1);
  expect(late, "but only about once in five minutes").toBeLessThanOrEqual(5);
  // Steady-state fallback polling is backed off to 30 s +/- 20% (~30 polls in
  // 15 minutes), well below the old ~300 polls at a fixed 3 s interval.
  const latePolls = polls - pollsBefore;
  expect(latePolls, "prompts still arrive while the tab is visible").toBeGreaterThanOrEqual(15);
  expect(latePolls, "fallback polling backs off to ~30 s instead of 3 s").toBeLessThanOrEqual(50);
});

test("@hosted a hidden refused shell pauses fallback polling and reconciles when visible", async ({
  page,
}) => {
  test.setTimeout(120_000);
  // Install at a fixed timestamp before the target pause time so `pauseAt`
  // below never races ahead of real wall-clock time during slow page loads.
  await page.clock.install({ time: new Date("2026-01-01T00:00:00Z") });
  let attempts = 0;
  await page.routeWebSocket(/\/permission\/events\/ws/, (ws) => {
    attempts++;
    ws.close();
  });
  let polls = 0;
  let pendingPayload: unknown[] = [];
  let responseGate: Promise<void> = Promise.resolve();
  let releaseResponseGate: () => void = () => {};
  await page.route("**/permission/pending", async (route) => {
    polls++;
    await responseGate;
    return route.fulfill({ json: pendingPayload });
  });
  await page.goto(shellUrl!);
  await expect.poll(() => attempts).toBeGreaterThan(0);
  await expect.poll(() => polls).toBeGreaterThan(0);

  // Freeze fake time after initial load so only explicit `clock.runFor(...)`
  // advances timers. This prevents real wall-clock time during `expect.poll`
  // from drifting across backoff boundaries or letting a 30 s regression pass.
  await page.clock.pauseAt(new Date("2026-01-01T00:05:00Z"));

  // Step the paused clock in 1 s increments until exactly one fallback poll
  // reaches the route handler. Stepping <= 1 s at a time ensures at most one
  // poll fires per call (eliminating multi-poll races across 40 s jumps and
  // 30 s vs 36 s jitter misses) and leaves the next ceiling poll >= 23 s away.
  const advanceToOnePoll = async (maxSeconds = 42) => {
    const before = polls;
    for (let i = 0; i < maxSeconds && polls === before; i++) {
      await page.clock.runFor(1_000);
      await new Promise((r) => setTimeout(r, 25));
    }
    expect(polls, "expected a fallback poll within the backoff ceiling").toBe(before + 1);
  };

  // Back off to the 30 s ceiling while visible, then step to one single
  // ceiling poll so no extra pre-hide fetch is in flight when we flip hidden.
  for (let i = 0; i < 4; i++) {
    await advanceToOnePoll();
  }

  await page.evaluate(() => {
    Object.defineProperty(document, "hidden", { configurable: true, get: () => true });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  const pollsWhenHidden = polls;
  const attemptsWhenHidden = attempts;

  // Five minutes hidden (including refused WS retries): zero fallback polls,
  // while WebSocket reconnect attempts continue in the background.
  for (let i = 0; i < 30; i++) {
    await page.clock.runFor(10_000);
    await new Promise((r) => setTimeout(r, 15));
  }
  expect(polls, "a hidden tab must not issue fallback polls").toBe(pollsWhenHidden);
  expect(attempts, "a hidden tab still retries the permission WebSocket").toBeGreaterThan(
    attemptsWhenHidden,
  );

  // Returning to the tab reconciles immediately and resumes from 3 s.
  await page.evaluate(() => {
    Object.defineProperty(document, "hidden", { configurable: true, get: () => false });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await expect
    .poll(() => polls, { message: "becoming visible must reconcile immediately" })
    .toBeGreaterThan(pollsWhenHidden);
  const pollsAfterImmediate = polls;

  // First resumed poll fires within 3 s + 20% jitter (<= 3.6 s), not 30 s.
  // Because the fake clock is paused, real time spent in `expect.poll` does
  // not advance page timers, so a missing backoff reset cannot pass here.
  await page.clock.runFor(4_000);
  await expect
    .poll(() => polls, {
      timeout: 5_000,
      message: "fallback polling must resume at ~3 s after becoming visible",
    })
    .toBeGreaterThan(pollsAfterImmediate);

  // Step through three full poll cycles (6 s -> 12 s -> 24 s -> 30 s) so the
  // next fallback poll is guaranteed to be at the 30 s ceiling (24 s..36 s),
  // then hold the delivering poll's response until the clock stops moving so
  // the 2 s countdown cannot tick down during `clock.runFor`.
  for (let i = 0; i < 3; i++) {
    await advanceToOnePoll();
  }
  const lateNonce = "1".repeat(32);
  pendingPayload = [
    {
      nonce: lateNonce,
      author: "delegate",
      message: "Late polled prompt",
      labels: ["Allow", "Deny"],
      delegate_key: "test-delegate-key",
      caller: { kind: "none", hash: null },
      remaining_secs: 2,
    },
  ];
  responseGate = new Promise<void>((r) => {
    releaseResponseGate = r;
  });
  await advanceToOnePoll();
  releaseResponseGate();
  responseGate = Promise.resolve();

  const lateCard = page.locator(`#__freenet_perm_overlay .fn-card[data-nonce="${lateNonce}"]`);
  await expect(lateCard).toBeVisible();
  await expect(lateCard.locator(".fn-timer")).toHaveText("Auto-deny in 2s");

  // Server expires the prompt; advancing 3.5 s (2 s countdown + 1 s grace)
  // triggers the one-shot post-expiry reconcile while the next backed-off poll
  // is genuinely >= 23 s away.
  const pollsBeforeExpiry = polls;
  pendingPayload = [];
  await page.clock.runFor(3_500);
  await expect(lateCard).toBeHidden({ timeout: 5_000 });
  expect(polls, "post-expiry grace must trigger exactly one reconcile poll").toBe(
    pollsBeforeExpiry + 1,
  );
});

test("@hosted the app iframe never receives the user token", async ({ page }) => {
  const traffic = recordPermissionTraffic(page);
  const frameRequests: { url: string; headers: Record<string, string> }[] = [];
  page.on("requestfinished", async (req) => {
    if (req.frame() === page.mainFrame()) return;
    frameRequests.push({ url: req.url(), headers: await req.allHeaders() });
  });
  await page.goto(shellUrl!);
  await expect(page.frameLocator("#app").locator("body")).toBeVisible();
  await expect.poll(() => traffic.pending.length).toBeGreaterThan(0);
  const token = traffic.pending[0].headers[TOKEN_HEADER];
  expect(token).toBeTruthy();
  await expect.poll(() => frameRequests.length).toBeGreaterThan(0);

  for (const r of frameRequests) {
    expect(r.headers[TOKEN_HEADER], `iframe request ${r.url} must carry no token`).toBeUndefined();
    expect(r.url.includes(token!), `iframe request ${r.url} must not contain the token`).toBe(
      false,
    );
  }
  for (const frame of page.frames()) {
    if (frame === page.mainFrame()) continue;
    expect(frame.url().includes(token!), "an iframe URL must not contain the token").toBe(false);
  }
});

test("the shell sends no user token on the permission routes of a node that is not hosted", async ({
  page,
}) => {
  const traffic = recordPermissionTraffic(page);
  await page.goto(shellUrl!);
  await expect.poll(() => traffic.pending.length).toBeGreaterThan(0);
  await expect.poll(() => traffic.sockets.length).toBeGreaterThan(0);

  expect(traffic.pending[0].headers[TOKEN_HEADER]).toBeUndefined();
  expect(traffic.pending[0].status).toBe(200);
  expect(new URL(traffic.sockets[0]).searchParams.has("userToken")).toBe(false);
});
