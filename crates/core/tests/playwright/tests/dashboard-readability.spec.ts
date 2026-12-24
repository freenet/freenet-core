import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test, expect, type Page } from "@playwright/test";

// Text contrast, button size, the phone header and the peer page's ring label
// on the local dashboard and the permission pages.
//
// Why Playwright. Contrast is a property of the painted result: a colour that
// is fine on its own fell to 3.82:1 because its element set `opacity: 0.6`. A
// button's size comes from its font, and whether a label is cut off depends on
// how the engine rounds glyph widths. None of that is visible to a Rust
// assertion on the markup.
//
// The limits are WCAG 2.2 AA: 4.5:1 for normal text, 24x24 px for targets.

const shellUrl = process.env.FREENET_SHELL_URL;
const origin = shellUrl ? new URL(shellUrl).origin : undefined;

test.skip(
  !shellUrl,
  "FREENET_SHELL_URL is not set; run via `cargo test --test playwright_shell`",
);

const THEMES = ["light", "dark"] as const;

type Reading = { what: string; ratio: number };

/// Contrast of every visible text element under `root`, as painted: each
/// ancestor's background, `brightness()` and opacity is composited in order.
/// Disabled controls are left out, as WCAG 1.4.3 does.
async function contrastReadings(page: Page, root: string): Promise<Reading[]> {
  return page.evaluate((rootSel) => {
    type Rgb = [number, number, number];
    const canvas = document.createElement("canvas");
    canvas.width = canvas.height = 1;
    const cx = canvas.getContext("2d", { willReadFrequently: true })!;
    // Through a canvas, so `color-mix()` results parse in every engine.
    const parse = (css: string): [Rgb, number] => {
      cx.clearRect(0, 0, 1, 1);
      cx.fillStyle = css;
      cx.fillRect(0, 0, 1, 1);
      const [r, g, b, a] = cx.getImageData(0, 0, 1, 1).data;
      return [[r, g, b], a / 255];
    };
    const mix = (a: Rgb, b: Rgb, t: number) =>
      a.map((v, i) => v * (1 - t) + b[i] * t) as Rgb;
    const luminance = (c: Rgb) => {
      const [r, g, b] = c.map((v) => {
        const s = v / 255;
        return s <= 0.04045 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
      });
      return 0.2126 * r + 0.7152 * g + 0.0722 * b;
    };
    const ratio = (el: Element) => {
      const chain: Element[] = [];
      for (let n: Element | null = el; n; n = n.parentElement) chain.unshift(n);
      const paint = (i: number, backdrop: Rgb, withText: boolean): Rgb => {
        if (i === chain.length) {
          if (!withText) return backdrop;
          const style = getComputedStyle(el);
          const svg = el.namespaceURI === "http://www.w3.org/2000/svg";
          const [text, alpha] = parse(svg ? style.fill : style.color);
          return mix(backdrop, text, alpha);
        }
        const style = getComputedStyle(chain[i]);
        const [bg, alpha] = parse(style.backgroundColor);
        const light = Number(/brightness\(([\d.]+)\)/.exec(style.filter)?.[1] ?? 1);
        const inner = paint(i + 1, mix(backdrop, bg, alpha), withText).map((v) =>
          Math.min(255, v * light),
        ) as Rgb;
        return mix(backdrop, inner, Number(style.opacity));
      };
      const a = luminance(paint(0, [255, 255, 255], true));
      const b = luminance(paint(0, [255, 255, 255], false));
      return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);
    };
    return [...document.querySelectorAll(`${rootSel}, ${rootSel} *`)]
      .filter(
        (el) =>
          !el.matches("script, style, option, :disabled, :disabled *") &&
          el.getClientRects().length > 0 &&
          [...el.childNodes].some(
            (n) => n.nodeType === Node.TEXT_NODE && n.textContent!.trim(),
          ),
      )
      .map((el) => ({
        what: `<${el.tagName.toLowerCase()} class="${el.getAttribute("class") ?? ""}"> ${el.textContent!.trim().slice(0, 50)}`,
        ratio: ratio(el),
      }));
  }, root);
}

async function expectReadable(page: Page, root: string, atLeast: number) {
  const readings = await contrastReadings(page, root);
  expect(
    readings.length,
    `too little text found under ${root}: this check has stopped covering it`,
  ).toBeGreaterThanOrEqual(atLeast);
  expect(
    readings
      .filter((r) => r.ratio < 4.5)
      .map((r) => `${r.ratio.toFixed(2)}:1 ${r.what}`),
    `text under 4.5:1 in ${root}`,
  ).toEqual([]);
}

/// The same check with the pointer on each button under `root` in turn, which is
/// when it is read most closely: a hover style can change the colours.
async function expectReadableOnHover(page: Page, root: string) {
  const buttons = await page.locator(`${root} button`).all();
  expect(buttons.length, `no buttons under ${root}`).toBeGreaterThan(0);
  for (const button of buttons) {
    await button.hover();
    await page.evaluate(() =>
      Promise.all(document.getAnimations().map((a) => a.finished)),
    );
    await expectReadable(page, root, 2);
  }
}

/// Visible buttons under 24x24 px.
async function smallButtons(page: Page): Promise<string[]> {
  return page.evaluate(() =>
    [...document.querySelectorAll("button")]
      .map((b) => ({ b, r: b.getBoundingClientRect() }))
      .filter(({ r }) => r.width > 0 && (r.width < 23.99 || r.height < 23.99))
      .map(({ b, r }) => `${r.width}x${r.height} ${b.className}`),
  );
}

/// The harness node has no peers and no public address, so it never renders
/// these hints or a filled contract table. The markup is modelled on what
/// `cards.rs` and `peer_detail.rs` emit. The update badge is shown too.
async function addDiagnostics(page: Page) {
  await page.evaluate(() => {
    document.getElementById("update-badge")!.hidden = false;
    const card = document.createElement("div");
    card.className = "card";
    card.id = "pw-hints";
    const row =
      '<tr><td><a href="/contract/x" class="key-link"><code>771DvtPM...</code></a>' +
      '<button type="button" class="copy-key" title="Copy contract key">&#x2398;</button></td></tr>';
    card.innerHTML =
      '<p class="external-addr">External address: <code>203.0.113.7</code></p>' +
      '<p class="muted-hint">Peers can see your IP address. <a href="https://freenet.org/">Learn more</a>.</p>' +
      '<p class="external-addr muted">External address: discovering...</p>' +
      '<details class="diagnostics-muted" open><summary>3 recent connection attempt(s) failed ' +
      '<span class="muted-hint">(normal)</span></summary><ul><li><code>203.0.113.8:1</code>: timed out</li></ul></details>' +
      '<div><code>203.0.113.8:1</code><button type="button" class="copy-btn-inline" title="Copy address">&#x2398;</button></div>' +
      '<div class="telemetry-prompt-header"><h2>Telemetry</h2><button type="button" class="telemetry-dismiss-btn">&times;</button></div>' +
      `<div class="table-wrap"><table><tbody>${row}${row}${row}</tbody></table></div>`;
    document.querySelector("#dash-panel-diagnostics")!.appendChild(card);
  });
}

/// Open the dashboard and stop its 5 s auto-refresh, which would replace
/// <main> and with it whatever a test added.
async function openHome(page: Page) {
  await page.goto(`${origin}/`, { waitUntil: "domcontentloaded" });
  await expect(page.locator("main .card:visible").first()).toBeVisible();
  await page.route(`${origin}/`, (route) => route.abort());
}

test.describe("readable text", () => {
  for (const theme of THEMES) {
    test(`dashboard text reaches 4.5:1 in the ${theme} theme`, async ({
      page,
    }) => {
      // Reduced motion: rows otherwise fade in from opacity 0.
      await page.emulateMedia({ colorScheme: theme, reducedMotion: "reduce" });
      await openHome(page);
      await expectReadable(page, "body", 10);
      await page.locator("#dash-tab-diagnostics").click();
      await addDiagnostics(page);
      await expectReadable(page, "#pw-hints", 10);
      await expectReadable(page, "body", 20);
    });

    test(`Apps and permissions text reaches 4.5:1 in the ${theme} theme`, async ({
      page,
    }) => {
      await page.emulateMedia({ colorScheme: theme });
      await page.goto(`${origin}/permission/apps`);
      await expect(page.locator("#list")).not.toContainText("Loading...");
      await page.evaluate(() => {
        const error = document.getElementById("error")!;
        error.textContent = "Could not load the list.";
        error.hidden = false;
        for (const d of document.querySelectorAll("details")) d.open = true;
        // One remembered answer, as the page's script builds it.
        const row = document.createElement("div");
        row.className = "row";
        row.innerHTML =
          '<div class="what">May run in the background<div class="app">771DvtPM</div></div><button>Revoke</button>';
        document.getElementById("list")!.appendChild(row);
      });
      await expectReadable(page, ".card", 8);
    });

    // Rendered from the template: a live prompt needs an app asking for one.
    test(`permission prompt text reaches 4.5:1 in the ${theme} theme`, async ({
      page,
    }) => {
      const template = readFileSync(
        join(
          __dirname,
          "../../../src/server/client_api/permission_prompts/assets/permission_prompt.html",
        ),
        "utf8",
      );
      await page.emulateMedia({ colorScheme: theme });
      await page.setContent(
        template
          .replace(/<script>[\s\S]*<\/script>/, "")
          .replace(
            "{buttons_html}",
            '<button class="btn primary">Allow</button><button class="btn">Deny</button>',
          )
          .replaceAll("{{", "{")
          .replaceAll("}}", "}")
          .replace('<details class="tech">', '<details class="tech" open>'),
      );
      await expectReadable(page, "#prompt", 10);
      await expectReadableOnHover(page, "#prompt .buttons");
    });

    test(`the prompt shown over an app reaches 4.5:1 in the ${theme} theme`, async ({
      page,
    }) => {
      // Stand in for the node's permission socket, so the shell builds a real
      // card without a delegate asking for one.
      let push: ((frame: string) => void) | null = null;
      await page.routeWebSocket(/\/permission\/events\/ws/, (ws) => {
        push = (frame) => ws.send(frame);
      });
      const reconciled = page.waitForResponse(/\/permission\/pending$/);
      await page.emulateMedia({ colorScheme: theme });
      await page.goto(shellUrl!);
      await expect.poll(() => push !== null).toBe(true);
      // The shell hides cards the node does not list, so let that finish first.
      await (await reconciled).finished();
      push!(
        JSON.stringify({
          event: "prompt_added",
          data: {
            nonce: "0".repeat(32),
            author: "delegate",
            message: "Playwright test prompt",
            labels: ["Allow", "Deny"],
            delegate_key: "test-delegate-key",
            caller: { kind: "none", hash: null },
          },
        }),
      );
      const buttons = "#__freenet_perm_overlay .fn-btns";
      await expect(page.locator(`${buttons} button.primary`)).toBeVisible();
      await expectReadable(page, buttons, 2);
      await expectReadableOnHover(page, buttons);
    });

    // Rendered from the template: the page needs a program asking for access.
    test(`program approval text reaches 4.5:1 in the ${theme} theme`, async ({
      page,
    }) => {
      const template = readFileSync(
        join(
          __dirname,
          "../../../src/server/client_api/app_grants/assets/approve.html",
        ),
        "utf8",
      );
      await page.emulateMedia({ colorScheme: theme });
      await page.setContent(
        template
          .replace(/<script[\s\S]*<\/script>/, "")
          // The page's script enables Allow after a short delay.
          .replace('id="allow" disabled', 'id="allow"'),
      );
      await expect(page.locator("button.allow")).toBeEnabled();
      await expectReadable(page, ".card", 7);
      await expectReadableOnHover(page, ".card .buttons");
    });
  }
});

test.describe("buttons", () => {
  for (const width of [1440, 390]) {
    test(`every dashboard button is at least 24x24 px at ${width} px`, async ({
      page,
    }) => {
      await page.setViewportSize({ width, height: 900 });
      await openHome(page);
      await expect(page.locator("header .copy-btn")).toHaveCount(2);
      expect(await smallButtons(page)).toEqual([]);
      await page.locator("#dash-tab-diagnostics").click();
      await addDiagnostics(page);
      expect(await smallButtons(page)).toEqual([]);
      // Growing the button must not make it cover the one in the next row.
      const boxes = await page
        .locator("#pw-hints .copy-key")
        .evaluateAll((els) =>
          els.map((e) => e.getBoundingClientRect().toJSON()),
        );
      expect(boxes).toHaveLength(3);
      for (let i = 1; i < boxes.length; i++) {
        expect(boxes[i].top).toBeGreaterThanOrEqual(boxes[i - 1].bottom - 0.01);
      }
    });
  }
});

// One page load for every width, to keep the shared suite short. 344 and 500 px
// sit just above widths where the row once ran out of room again.
test("the phone header fits two rows and labels both ids", async ({ page }) => {
  await openHome(page);
  // The second is what the page puts there when the node stops answering.
  const uptimes = ["Up 123d 23h", "Not responding"];
  const states = uptimes.flatMap((uptime) =>
    [false, true].map((update) => ({ uptime, update })),
  );
  for (const width of [500, 390, 360, 344, 321, 320]) {
    for (const { uptime, update } of states) {
      const at = `at ${width} px with "${uptime}"${update ? " and an update offered" : ""}`;
      await page.setViewportSize({ width, height: 844 });
      await page.evaluate(({ uptime, update: offerUpdate }) => {
        document.querySelector(".uptime")!.textContent = uptime;
        document.getElementById("version-badge")!.textContent = "v0.2.180";
        const badge = document.getElementById("update-badge")!;
        badge.textContent = "Update: v0.2.181";
        badge.hidden = !offerUpdate;
      }, { uptime, update });
      if (!update) {
        await expect(page.locator(".uptime"), `uptime ${at}`).toBeVisible();
      }
      // Rows: visible header items whose vertical extents do not overlap.
      const rows = await page.evaluate(() => {
        const boxes = [...document.querySelectorAll("header *")]
          .filter((e) => e.children.length === 0)
          .map((e) => e.getBoundingClientRect())
          .filter((r) => r.width > 0)
          .sort((a, b) => a.top - b.top);
        let count = 0;
        let bottom = -Infinity;
        for (const r of boxes) {
          if (r.top >= bottom - 1) count++;
          bottom = Math.max(bottom, r.bottom);
        }
        return count;
      });
      expect(rows, `header rows ${at}`).toBeLessThanOrEqual(2);
      for (const [text, id] of [
        ["Peer ID", "#peer-id"],
        ["Pub key", "#pub-key"],
      ]) {
        const label = page.locator("header .pub-key-label", { hasText: text });
        await expect(label, `${text} ${at}`).toBeVisible();
        await expect(page.locator(id), `${id} ${at}`).toBeVisible();
        const l = (await label.boundingBox())!;
        const v = (await page.locator(id).boundingBox())!;
        expect(v.width, `${id} wide enough to read ${at}`).toBeGreaterThan(40);
        const gap = v.x - (l.x + l.width);
        expect(gap, `${text} sits just before its value ${at}`).toBeGreaterThan(
          0,
        );
        expect(gap, `${text} sits just before its value ${at}`).toBeLessThan(
          12,
        );
        expect(
          Math.abs(l.y + l.height / 2 - (v.y + v.height / 2)),
          `${text} is on the same row as its value ${at}`,
        ).toBeLessThan(6);
      }
      expect(
        await page.evaluate(
          () =>
            document.documentElement.scrollWidth -
            document.documentElement.clientWidth,
        ),
        `document scrolls horizontally ${at}`,
      ).toBeLessThanOrEqual(0);
    }
  }
});

// The harness node has no peers, so no real peer page exists here. The
// not-found page carries the same stylesheet; the card is what `header_card`
// and `mini_ring` emit for a peer at the far left and far right of the ring,
// where the label has the least room. Rust covers every other pair
// (`mini_ring_labels_fit_and_never_overlap`).
test.describe("peer page ring", () => {
  for (const width of [1440, 390]) {
    test(`the "this peer" label is not cut off at ${width} px`, async ({
      page,
    }) => {
      await page.setViewportSize({ width, height: 900 });
      await page.goto(`${origin}/peer/203.0.113.1:9`);
      await page.route(`${origin}/peer/**`, (route) => route.abort());
      const problems = await page.evaluate(async () => {
        await document.fonts.load('15px "IBM Plex Mono"');
        const main = document.querySelector("main")!;
        const out: string[] = [];
        for (const [x, anchor] of [
          [83, "end"],
          [157, "start"],
        ]) {
          main.innerHTML =
            '<div class="card"><div class="peer-head"><div class="who"><div class="addr"><code>203.0.113.111:58205</code></div></div>' +
            '<svg viewBox="0 0 240 100" class="mini-ring"><circle cx="120" cy="50" r="28" class="ring"/>' +
            `<text x="${x}" y="54" text-anchor="${anchor}">this peer</text></svg></div></div>`;
          const svg = main.querySelector("svg")!;
          const box = svg.getBoundingClientRect();
          const text = svg.querySelector("text")!.getBoundingClientRect();
          const card = main.querySelector(".card")!.getBoundingClientRect();
          const who = main.querySelector(".who")!.getBoundingClientRect();
          if (text.width < 30) out.push(`${anchor}: label not drawn`);
          if (
            getComputedStyle(svg).overflow !== "visible" &&
            (text.left < box.left || text.right > box.right)
          )
            out.push(
              `${anchor}: clipped, text ${text.left}..${text.right} in ${box.left}..${box.right}`,
            );
          if (text.right > card.right || text.left < who.right)
            out.push(`${anchor}: label leaves its side of the card`);
        }
        return out;
      });
      expect(problems).toEqual([]);
    });
  }
});
