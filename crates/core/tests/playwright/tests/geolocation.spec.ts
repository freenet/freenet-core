import { test, expect, type Frame, type Page } from "@playwright/test";

// Geolocation for apps in the sandboxed app frame (freenet-core#4014).
//
// The app frame has an opaque origin, which every engine refuses geolocation
// to. geolocation_shim.js (injected into each app page) forwards the standard
// navigator.geolocation calls to the shell; the shell asks the user PER APP in
// its own bar and calls the real API (makeGeoBroker in shell_bridge.js).
//
// The browser's own geolocation grant is per ORIGIN, and every app on a node
// shares the node's origin, so these tests grant it up front for the whole
// origin. That is the case the per-app consent exists for: with the browser
// grant already in place, an app must still get nothing until its own bar is
// answered.
//
// FREENET_SHELL_URL_B is a second contract (the same fixture under another
// signing key), published by shell_smoke_via_playwright.

const shellUrl = process.env.FREENET_SHELL_URL;
const shellUrlB = process.env.FREENET_SHELL_URL_B;
const POSITION = { latitude: 48.8584, longitude: 2.2945 };

test.beforeAll(() => {
  if (!shellUrl) {
    throw new Error(
      "FREENET_SHELL_URL is not set (normally exported by playwright_shell.rs)",
    );
  }
});

async function openApp(page: Page, url: string): Promise<Frame> {
  await page.context().grantPermissions(["geolocation"], {
    origin: new URL(url).origin,
  });
  await page.context().setGeolocation(POSITION);
  await page.goto(url);
  return appFrame(page);
}

async function appFrame(page: Page): Promise<Frame> {
  let frame: Frame | undefined;
  await expect
    .poll(() => {
      frame = page.frames().find((f) => f.url().includes("__sandbox"));
      return !!frame;
    })
    .toBe(true);
  // The shim is the last injected script; wait until it has run.
  await frame!.waitForFunction(
    () =>
      typeof navigator.geolocation?.getCurrentPosition === "function" &&
      document.readyState !== "loading",
  );
  return frame!;
}

// Starts a request in the app frame using the standard API, the way an app
// does, and records what comes back in window.__geo.
async function request(frame: Frame, kind: "get" | "watch"): Promise<void> {
  await frame.evaluate((k) => {
    const w = window as unknown as { __geo?: unknown[] };
    w.__geo = w.__geo || [];
    const ok = (p: GeolocationPosition) =>
      w.__geo!.push({
        ok: true,
        lat: p.coords.latitude,
        lon: p.coords.longitude,
      });
    const err = (e: GeolocationPositionError) =>
      w.__geo!.push({ ok: false, code: e.code });
    if (k === "get") navigator.geolocation.getCurrentPosition(ok, err);
    else navigator.geolocation.watchPosition(ok, err);
  }, kind);
}

type Result = { ok: boolean; lat?: number; lon?: number; code?: number };
async function results(frame: Frame): Promise<Result[]> {
  return frame.evaluate(
    () => (window as unknown as { __geo?: Result[] }).__geo || [],
  );
}

const bar = (page: Page) =>
  page.getByRole("dialog", { name: "Location request" });
const choice = (page: Page, c: "once" | "always" | "deny") =>
  page.locator(`[data-geo-choice="${c}"]`);

// The bar ignores clicks until 600 ms after it is painted (against
// click-timing tricks); data-armed says when a click counts.
const armed = (page: Page) =>
  expect(bar(page)).toHaveAttribute("data-armed", "1");
// A real mouse click: onto the button, then a click a few pixels away, so
// the pointer moved inside the bar first (a mouse press that did not move
// there does not count).
async function clickChoice(page: Page, c: "once" | "always" | "deny") {
  const b = choice(page, c);
  await b.hover();
  await b.click({ position: { x: 3, y: 3 } });
}
async function answer(page: Page, c: "once" | "always" | "deny") {
  await expect(bar(page)).toBeVisible();
  await armed(page);
  await clickChoice(page, c);
  await expect(bar(page)).toHaveCount(0);
}

test("an app gets a position only after its own Allow", async ({ page }) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  // Asking is not consent: nothing has reached the app.
  await page.waitForTimeout(500);
  expect(await results(frame)).toEqual([]);
  // The bar is the shell's, not the app's: it is not inside the app frame.
  expect(await frame.locator("[data-geo-choice]").count()).toBe(0);

  await answer(page, "once");
  await expect
    .poll(() => results(frame))
    .toEqual([{ ok: true, lat: POSITION.latitude, lon: POSITION.longitude }]);
  // Allow once holds for this page without asking again.
  await request(frame, "get");
  await expect.poll(async () => (await results(frame)).length).toBe(2);
  await expect(bar(page)).toHaveCount(0);
});

test("Deny gives PERMISSION_DENIED and is not asked again", async ({
  page,
}) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await answer(page, "deny");
  await expect.poll(() => results(frame)).toEqual([{ ok: false, code: 1 }]);
  // A hostile app that keeps asking gets no new bar.
  for (let i = 0; i < 5; i++) await request(frame, i % 2 ? "watch" : "get");
  await expect.poll(async () => (await results(frame)).length).toBe(6);
  expect((await results(frame)).every((r) => !r.ok && r.code === 1)).toBe(true);
  await expect(bar(page)).toHaveCount(0);
});

test("Deny survives a reload of the shell page", async ({ page }) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await answer(page, "deny");
  await expect.poll(() => results(frame)).toEqual([{ ok: false, code: 1 }]);
  // An app can force a fresh shell page; the Deny must not reset with it.
  await page.reload();
  const again = await appFrame(page);
  await request(again, "get");
  await expect.poll(() => results(again)).toEqual([{ ok: false, code: 1 }]);
  await expect(bar(page)).toHaveCount(0);
});

test("permissions.query reports the shell's per-app decision", async ({
  page,
}) => {
  const frame = await openApp(page, shellUrl!);
  const state = () =>
    frame.evaluate(async () => {
      const s = await navigator.permissions.query({ name: "geolocation" });
      return s.state;
    });
  // Without the shim answering it, the opaque-origin frame reads 'denied'
  // (or rejects), and map libraries then turn their location button off.
  expect(await state()).toBe("prompt");
  expect(await bar(page).count()).toBe(0);
  await request(frame, "get");
  await answer(page, "once");
  await expect.poll(state).toBe("granted");
});

// Runs `trigger` in the shell, then at once (same task, so no timing slack)
// presses "Allow" by keyboard (Enter keydown, then the click it makes).
// Returns whether the bar was still armed after the press.
async function triggerThenPress(page: Page, trigger: string) {
  return page.evaluate(async (code) => {
    await new Function("return (async () => {" + code + "})()")();
    const bar = document.querySelector('[aria-label="Location request"]')!;
    const b = document.querySelector('[data-geo-choice="once"]')!;
    b.dispatchEvent(
      new KeyboardEvent("keydown", { key: "Enter", bubbles: true }),
    );
    b.dispatchEvent(new MouseEvent("click", { bubbles: true, detail: 0 }));
    return bar.hasAttribute("data-armed");
  }, trigger);
}

// The press must not count, and once the bar has re-armed a click does.
async function expectRearmed(page: Page, frame: Frame, trigger: string) {
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  await armed(page);
  expect(await triggerThenPress(page, trigger)).toBe(false);
  await expect(bar(page)).toBeVisible();
  expect(await results(frame)).toEqual([]);
  await armed(page);
  await clickChoice(page, "once");
  await expect(bar(page)).toHaveCount(0);
  await expect.poll(async () => (await results(frame)).length).toBe(1);
}

test("a bar uncovered by another shell bar re-arms", async ({ page }) => {
  // Another fixed shell bar comes and goes over the location bar, as the
  // notification bar would.
  const frame = await openApp(page, shellUrl!);
  await expectRearmed(
    page,
    frame,
    `const d = document.createElement("div");
     d.style.position = "fixed";
     document.body.appendChild(d);
     await new Promise((r) => setTimeout(r, 0));
     document.body.removeChild(d);
     await new Promise((r) => setTimeout(r, 0));`,
  );
});

test("a bar shown and hidden by style re-arms", async ({ page }) => {
  // The delegate permission overlay is fixed by stylesheet and toggled by
  // display.
  const frame = await openApp(page, shellUrl!);
  await page.evaluate(() => {
    const st = document.createElement("style");
    st.textContent = "#t-overlay{position:fixed;inset:0;display:none}";
    document.head.appendChild(st);
    const d = document.createElement("div");
    d.id = "t-overlay";
    document.body.appendChild(d);
  });
  await expectRearmed(
    page,
    frame,
    `const d = document.getElementById("t-overlay");
     d.style.display = "block";
     await new Promise((r) => setTimeout(r, 0));
     d.style.display = "none";
     await new Promise((r) => setTimeout(r, 0));`,
  );
});

test("a shell overlay removed from over the bar re-arms", async ({ page }) => {
  // The overlay was there before the bar; only its removal happens now.
  const frame = await openApp(page, shellUrl!);
  await page.evaluate(() => {
    const d = document.createElement("div");
    d.id = "t-overlay";
    d.style.cssText = "position:fixed;top:0;left:0;width:1px;height:1px";
    document.body.appendChild(d);
  });
  await expectRearmed(
    page,
    frame,
    `document.getElementById("t-overlay").remove();
     await new Promise((r) => setTimeout(r, 0));`,
  );
});

test("a shell overlay hidden by style re-arms", async ({ page }) => {
  const frame = await openApp(page, shellUrl!);
  await page.evaluate(() => {
    const st = document.createElement("style");
    st.textContent =
      "#t-overlay{position:fixed;top:0;left:0;width:1px;height:1px}";
    document.head.appendChild(st);
    const d = document.createElement("div");
    d.id = "t-overlay";
    document.body.appendChild(d);
  });
  await expectRearmed(
    page,
    frame,
    `document.getElementById("t-overlay").style.display = "none";
     await new Promise((r) => setTimeout(r, 0));`,
  );
});

test("an element that cannot cover the bar does not re-arm it", async ({
  page,
}) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  await armed(page);
  expect(
    await triggerThenPress(
      page,
      `const d = document.createElement("div");
       document.body.appendChild(d);
       await new Promise((r) => setTimeout(r, 0));
       d.remove();
       await new Promise((r) => setTimeout(r, 0));`,
    ),
  ).toBe(true);
  await expect(bar(page)).toHaveCount(0);
  await expect.poll(async () => (await results(frame)).length).toBe(1);
});

test("the bar re-arms when the tab becomes visible", async ({ page }) => {
  const frame = await openApp(page, shellUrl!);
  await expectRearmed(
    page,
    frame,
    `document.dispatchEvent(new Event("visibilitychange"));`,
  );
});

test("the bar re-arms when focus comes back from another window", async ({
  page,
}) => {
  // An app's popup placed over the bar takes focus away from the page.
  const frame = await openApp(page, shellUrl!);
  await expectRearmed(
    page,
    frame,
    // No blur or focus event reaches the shell window when focus was in
    // the app frame; the bar notices from document.hasFocus() alone.
    `const real = document.hasFocus.bind(document);
     document.hasFocus = () => false;
     await new Promise((r) => setTimeout(r, 300));
     document.hasFocus = real;`,
  );
});

test("focus moving from the app to the bar does not eat the click", async ({
  page,
}) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  await armed(page);
  // Focus within the page (the app frame to the shell): no re-arm.
  expect(
    await triggerThenPress(
      page,
      `window.dispatchEvent(new Event("blur"));
       await new Promise((r) => setTimeout(r, 20));
       window.dispatchEvent(new Event("focus"));`,
    ),
  ).toBe(true);
  await expect(bar(page)).toHaveCount(0);
  await expect.poll(async () => (await results(frame)).length).toBe(1);
});

test("the bar re-arms when fullscreen ends", async ({ page }) => {
  // Fullscreen puts the app frame above the bar.
  const frame = await openApp(page, shellUrl!);
  await expectRearmed(
    page,
    frame,
    `document.dispatchEvent(new Event("fullscreenchange"));`,
  );
});

test("no click counts while something is fullscreen", async ({ page }) => {
  // Fullscreen puts the app frame in the top layer, above the bar.
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  await armed(page);
  await page.evaluate(() =>
    Object.defineProperty(document, "fullscreenElement", {
      configurable: true,
      get: () => document.body,
    }),
  );
  await clickChoice(page, "once");
  await expect(bar(page)).toBeVisible();
  expect(await results(frame)).toEqual([]);
  await page.evaluate(() => {
    delete (document as unknown as { fullscreenElement?: unknown })
      .fullscreenElement;
  });
  await clickChoice(page, "once");
  await expect(bar(page)).toHaveCount(0);
  await expect.poll(async () => (await results(frame)).length).toBe(1);
});

test("no click counts while something is fullscreen (webkit name)", async ({
  page,
}) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  await armed(page);
  await page.evaluate(() =>
    Object.defineProperty(document, "webkitFullscreenElement", {
      configurable: true,
      get: () => document.body,
    }),
  );
  await clickChoice(page, "once");
  await expect(bar(page)).toBeVisible();
  expect(await results(frame)).toEqual([]);
});

test("a mouse press without moving inside the bar does not count", async ({
  page,
}) => {
  // What is left under a still pointer when a popup or a dropdown that
  // covered the bar closes.
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  await armed(page);
  const box = (await choice(page, "once").boundingBox())!;
  const x = box.x + box.width / 2;
  const y = box.y + box.height / 2;
  // One move event, landing on the button: the pointer arrives there
  // without moving inside the bar.
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.up();
  await expect(bar(page)).toBeVisible();
  expect(await results(frame)).toEqual([]);
  // Moving within the bar, then clicking, counts.
  await page.mouse.move(x + 3, y);
  await page.mouse.down();
  await page.mouse.up();
  await expect(bar(page)).toHaveCount(0);
  await expect.poll(async () => (await results(frame)).length).toBe(1);
});

test("a held key does not activate the bar", async ({ page }) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  // Space pressed before the bar was armed and released after (Space
  // activates on release).
  const early = await page.evaluate(() => {
    const bar = document.querySelector('[aria-label="Location request"]')!;
    const was = bar.hasAttribute("data-armed");
    document
      .querySelector('[data-geo-choice="once"]')!
      .dispatchEvent(new KeyboardEvent("keydown", { key: " ", bubbles: true }));
    return was;
  });
  expect(early).toBe(false);
  await armed(page);
  // Enter auto-repeat: a repeated keydown re-arms and does not count.
  const after = await page.evaluate(() => {
    const bar = document.querySelector('[aria-label="Location request"]')!;
    const b = document.querySelector('[data-geo-choice="once"]')!;
    b.dispatchEvent(new MouseEvent("click", { bubbles: true, detail: 0 }));
    b.dispatchEvent(
      new KeyboardEvent("keydown", {
        key: "Enter",
        repeat: true,
        bubbles: true,
      }),
    );
    b.dispatchEvent(new MouseEvent("click", { bubbles: true, detail: 0 }));
    return bar.hasAttribute("data-armed");
  });
  expect(after).toBe(false);
  await expect(bar(page)).toBeVisible();
  expect(await results(frame)).toEqual([]);
  // A real key press once armed is accepted.
  await armed(page);
  await choice(page, "once").focus();
  await page.keyboard.press("Enter");
  await expect(bar(page)).toHaveCount(0);
  await expect.poll(async () => (await results(frame)).length).toBe(1);
});

test("a press that started before the bar was armed does not count", async ({
  page,
}) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  // Press down before the bar is armed, release after: a click whose press
  // began while the bar could not yet be read.
  const wasArmed = await page.evaluate(() => {
    const bar = document.querySelector('[aria-label="Location request"]')!;
    const was = bar.hasAttribute("data-armed");
    const b = document.querySelector('[data-geo-choice="once"]')!;
    b.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
    return was;
  });
  expect(wasArmed).toBe(false);
  await armed(page);
  await page.evaluate(() => {
    const b = document.querySelector('[data-geo-choice="once"]')!;
    b.dispatchEvent(new MouseEvent("click", { bubbles: true, detail: 1 }));
  });
  await expect(bar(page)).toBeVisible();
  expect(await results(frame)).toEqual([]);
  // A keyboard activation whose key went down once armed is accepted.
  await page.evaluate(() => {
    const b = document.querySelector('[data-geo-choice="once"]')!;
    b.dispatchEvent(
      new KeyboardEvent("keydown", { key: "Enter", bubbles: true }),
    );
    b.dispatchEvent(new MouseEvent("click", { bubbles: true, detail: 0 }));
  });
  await expect(bar(page)).toHaveCount(0);
  await expect.poll(async () => (await results(frame)).length).toBe(1);
});

test("presses on the bar before it is armed keep it from arming", async ({
  page,
}) => {
  // A stream of taps where the bar is about to appear never reaches an
  // armed button.
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  const [first, last] = await page.evaluate(async () => {
    const bar = document.querySelector('[aria-label="Location request"]')!;
    const b = document.querySelector('[data-geo-choice="once"]')!;
    const first = bar.hasAttribute("data-armed");
    for (let i = 0; i < 15; i++) {
      b.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
      await new Promise((r) => setTimeout(r, 100));
    }
    return [first, bar.hasAttribute("data-armed")];
  });
  expect(first).toBe(false);
  expect(last).toBe(false);
  expect(await results(frame)).toEqual([]);
});

test("Allow while this tab is open does not survive a reload", async ({
  page,
}) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await answer(page, "once");
  await expect.poll(async () => (await results(frame)).length).toBe(1);
  await page.reload();
  const again = await appFrame(page);
  await request(again, "get");
  await expect(bar(page)).toBeVisible();
});

test("clearWatch in the app stops that watch only", async ({ page }) => {
  const frame = await openApp(page, shellUrl!);
  await frame.evaluate(() => {
    const w = window as unknown as {
      __a: number;
      __b: number;
      __ida: number;
    };
    w.__a = 0;
    w.__b = 0;
    w.__ida = navigator.geolocation.watchPosition(() => w.__a++);
    navigator.geolocation.watchPosition(() => w.__b++);
  });
  await answer(page, "once");
  const counts = () =>
    frame.evaluate(() => {
      const w = window as unknown as { __a: number; __b: number };
      return [w.__a, w.__b];
    });
  await expect.poll(counts).toEqual([1, 1]);
  await frame.evaluate(() =>
    navigator.geolocation.clearWatch(
      (window as unknown as { __ida: number }).__ida,
    ),
  );
  // Positions keep coming to the other watch, not to the cleared one.
  for (let i = 1; i <= 3; i++) {
    await page
      .context()
      .setGeolocation({ latitude: POSITION.latitude + i / 100, longitude: 2 });
  }
  await expect.poll(async () => (await counts())[1]).toBeGreaterThan(1);
  expect((await counts())[0]).toBe(1);
});

test("a Deny can be cleared on the permissions page", async ({ page }) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "get");
  await answer(page, "deny");
  await expect.poll(() => results(frame)).toEqual([{ ok: false, code: 1 }]);

  const apps = await page.context().newPage();
  await apps.goto(new URL("/permission/apps", shellUrl!).href);
  const clear = apps.locator("[data-geo-key]");
  await expect(clear).toHaveCount(1);
  await expect(clear).toHaveText("Clear");
  await clear.click();
  await expect(apps.locator("[data-geo-key]")).toHaveCount(0);

  // After a reload the app may ask again.
  await page.reload();
  const again = await appFrame(page);
  await request(again, "get");
  await expect(bar(page)).toBeVisible();
});

test("the permissions page shows a stored key as text", async ({ page }) => {
  await page.goto(shellUrl!);
  const hostile = 'freenet_geo:<img src=x onerror="window.__pwned=1">';
  await page.evaluate((k) => localStorage.setItem(k, "granted"), hostile);
  const apps = await page.context().newPage();
  await apps.goto(new URL("/permission/apps", shellUrl!).href);
  await expect(apps.locator("[data-geo-key]")).toHaveCount(1);
  expect(await apps.locator("img").count()).toBe(0);
  expect(
    await apps.evaluate(
      () => (window as unknown as { __pwned?: number }).__pwned,
    ),
  ).toBeUndefined();
});

test("a click arriving as the bar appears is ignored", async ({ page }) => {
  const frame = await openApp(page, shellUrl!);
  // Click "Allow once" in the same task the bar is added in, as a page timing
  // a lure would try to.
  await page.evaluate(() => {
    new MutationObserver((records) => {
      for (const r of records) {
        r.addedNodes.forEach((n) => {
          const b =
            n instanceof Element &&
            (n.querySelector('[data-geo-choice="once"]') as HTMLElement | null);
          if (b) b.click();
        });
      }
    }).observe(document.body, { childList: true });
  });
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
  await page.waitForTimeout(500);
  expect(await results(frame)).toEqual([]);
  await answer(page, "deny");
  await expect.poll(() => results(frame)).toEqual([{ ok: false, code: 1 }]);
});

test("Always is per app: another app on the same node is still asked", async ({
  page,
}) => {
  // The main per-app property: never skip it silently in the harness run.
  if (!shellUrlB) {
    test.skip(
      !process.env.FREENET_PLAYWRIGHT && !process.env.CI,
      "FREENET_SHELL_URL_B not set (second fixture app)",
    );
    throw new Error("FREENET_SHELL_URL_B is not set");
  }
  const frameA = await openApp(page, shellUrl!);
  await request(frameA, "get");
  await answer(page, "always");
  await expect.poll(async () => (await results(frameA)).length).toBe(1);

  // App A again in a new tab: no bar, position straight away.
  const pageA2 = await page.context().newPage();
  const frameA2 = await openApp(pageA2, shellUrl!);
  await request(frameA2, "get");
  await expect
    .poll(() => results(frameA2))
    .toEqual([{ ok: true, lat: POSITION.latitude, lon: POSITION.longitude }]);
  await expect(bar(pageA2)).toHaveCount(0);

  // App B, same browser, same origin, browser grant already given: asked,
  // and nothing until it answers.
  const pageB = await page.context().newPage();
  const frameB = await openApp(pageB, shellUrlB!);
  await request(frameB, "watch");
  await expect(bar(pageB)).toBeVisible();
  await pageB.waitForTimeout(500);
  expect(await results(frameB)).toEqual([]);
  await answer(pageB, "deny");
  await expect.poll(() => results(frameB)).toEqual([{ ok: false, code: 1 }]);
});

test("revoking on the permissions page stops the app at once", async ({
  page,
}) => {
  const frame = await openApp(page, shellUrl!);
  await request(frame, "watch");
  await answer(page, "always");
  await expect.poll(async () => (await results(frame)).length).toBe(1);

  const apps = await page.context().newPage();
  await apps.goto(new URL("/permission/apps", shellUrl!).href);
  const revoke = apps.locator("[data-geo-key]");
  await expect(revoke).toHaveCount(1);
  await revoke.click();
  await expect(apps.locator("[data-geo-key]")).toHaveCount(0);

  // The open app's watch ends with PERMISSION_DENIED.
  await expect
    .poll(async () => (await results(frame)).some((r) => r.code === 1))
    .toBe(true);
  // And it is asked again.
  await request(frame, "get");
  await expect(bar(page)).toBeVisible();
});

test("a frame nested inside the app cannot ask in the app's name", async ({
  page,
}) => {
  const frame = await openApp(page, shellUrl!);
  // A child frame of the app posts a well-formed request straight to the
  // shell. The shell accepts only its own app frame as the sender, so no bar
  // appears. (If it accepted, the request would show the bar, since the app
  // has no consent yet.)
  // The child says hello and asks, exactly as the shim would, then tells the
  // app frame it has run, so a child that never ran cannot pass this test.
  const POST =
    "var d='cccccccccccccccc';" +
    "window.top.postMessage({__freenet_geo__:true,doc:d,type:'hello'},'*');" +
    "window.top.postMessage({__freenet_geo__:true,doc:d,type:'get',id:1},'*');";
  // A listener on the shell page, added after the shell's own, sees the
  // child's messages only after the shell has handled them.
  await page.evaluate(() => {
    const w = window as unknown as { __seen?: number };
    w.__seen = 0;
    window.addEventListener("message", (e) => {
      if (e.data && e.data.__freenet_geo__ && e.data.doc === "c".repeat(16)) {
        w.__seen!++;
      }
    });
  });
  await frame.evaluate((post) => {
    const w = window as unknown as { __childRan?: boolean };
    window.addEventListener("message", (e) => {
      if (e.data === "child-ran") w.__childRan = true;
    });
    const child = document.createElement("iframe");
    child.setAttribute("sandbox", "allow-scripts");
    child.srcdoc =
      "<script>" +
      post +
      "window.parent.postMessage('child-ran','*');</script>";
    document.body.appendChild(child);
  }, POST);
  await expect
    .poll(() =>
      frame.evaluate(
        () => (window as unknown as { __childRan?: boolean }).__childRan,
      ),
    )
    .toBe(true);
  await expect
    .poll(() =>
      page.evaluate(() => (window as unknown as { __seen?: number }).__seen),
    )
    .toBe(2);
  expect(await bar(page).count()).toBe(0);
  // Control: the identical messages posted by the app frame itself do show
  // the bar, so the silence above is the source check alone.
  await frame.evaluate((post) => {
    new Function(post)();
  }, POST);
  await expect(bar(page)).toBeVisible();
});

test("the sandbox is unchanged", async ({ page }) => {
  await page.goto(shellUrl!);
  const sandbox = await page.locator("iframe#app").getAttribute("sandbox");
  expect(sandbox).not.toContain("allow-same-origin");
  const allow = (await page.locator("iframe#app").getAttribute("allow")) || "";
  expect(allow).not.toContain("geolocation");
});
