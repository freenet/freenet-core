// Executable unit test for the connecting page's bounded recovery logic in
// `errors/assets/connecting.html` (PR #4781, MAJOR #3): the retry-in-place must
// be TIME-BOUNDED (no 3s-forever loop). `connectingRecoveryDecision` returns the
// action for a given (`location.search`, `atTop`, `now`, `location.pathname`):
//
//   - no `_freload`           -> 'stamp' (start a bounded window, then retry)
//   - `_freload` within 2 min -> 'retry' (reload the same URL in place)
//   - `_freload` past 2 min   -> top-level under /vN/contract/web/ (as on the
//                                node's own host): 'dashboard'; framed, or any other
//                                path (a custom domain, where `/` is the app
//                                itself): 'giveup' (stop the loop, show a
//                                "reload the tab" message)
//
// Extract-verbatim-between-markers technique, same as the shell_bridge tests.
// Run via `npm test` in crates/core/src/server (wired into the lint-assets CI
// job). Exits non-zero on any mismatch.

import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { runInNewContext } from 'node:vm';

const here = dirname(fileURLToPath(import.meta.url));
const assetPath = join(here, 'errors/assets/connecting.html');
const src = readFileSync(assetPath, 'utf8');

const BEGIN = 'connecting-recovery-decision:BEGIN';
const END = 'connecting-recovery-decision:END';
const b = src.indexOf(BEGIN);
const e = src.indexOf(END);
if (b < 0 || e < 0 || e < b) {
  console.error(
    `FAIL: could not find ${BEGIN}/${END} markers in ${assetPath}. The ` +
      'decision function must stay bracketed so this test can extract it.',
  );
  process.exit(1);
}
const region = src.slice(b, e);
const fnStart = region.indexOf('function connectingRecoveryDecision(');
if (fnStart < 0) {
  console.error(
    'FAIL: no `function connectingRecoveryDecision(` between the markers.',
  );
  process.exit(1);
}
const connectingRecoveryDecision = new Function(
  `${region.slice(fnStart)}\nreturn connectingRecoveryDecision;`,
)();

let failures = 0;
let checks = 0;
function check(name, cond) {
  checks++;
  if (cond) {
    console.log(`  ok   ${name}`);
  } else {
    console.error(`  FAIL ${name}`);
    failures++;
  }
}

const NOW = 5_000_000;
const WINDOW_MS = 120000; // must match RECOVERY_MAX_MS in connecting.html

const APP_PATH = '/v1/contract/web/shared-key/';
check(
  'top-level app, no _freload -> stamp (preserve shared app link)',
  connectingRecoveryDecision('', true, NOW, APP_PATH).action === 'stamp',
);
check(
  'top-level v2 app, no _freload -> stamp',
  connectingRecoveryDecision('', true, NOW, '/v2/contract/web/shared-key/')
    .action === 'stamp',
);
// A top-level page without the contract prefix is on a custom domain, where the
// address bar shows clean URLs and `/` is this same app, not the dashboard.
// Going to `/` there lost the link and, with no stamp on `/`, reloaded every 3s
// without end. So: stamp, retry inside the window, then stop.
for (const path of [
  '/',
  '/room/42',
  '/v1/contract/web',
  '/v1/contract/website/key/',
  '/v2/contract/website/key/',
  '/vx/contract/web/key/',
  '/about/v1/contract/web/key/',
]) {
  check(
    `top-level custom-domain ${path}, no _freload -> stamp`,
    connectingRecoveryDecision('', true, NOW, path).action === 'stamp',
  );
  for (const elapsed of [0, WINDOW_MS - 1, WINDOW_MS, WINDOW_MS + 1, -60000]) {
    const want = elapsed >= 0 && elapsed < WINDOW_MS ? 'retry' : 'giveup';
    check(
      `top-level custom-domain ${path} at ${elapsed}ms -> ${want}`,
      connectingRecoveryDecision(
        `?_freload=${NOW - elapsed}-0`,
        true,
        NOW,
        path,
      ).action === want,
    );
  }
}
for (const path of [APP_PATH, '/v2/contract/web/shared-key/']) {
  for (const elapsed of [0, WINDOW_MS - 1, WINDOW_MS, WINDOW_MS + 1, -60000]) {
    const want = elapsed >= 0 && elapsed < WINDOW_MS ? 'retry' : 'dashboard';
    check(
      `top-level app ${path} at ${elapsed}ms -> ${want}`,
      connectingRecoveryDecision(
        `?_freload=${NOW - elapsed}-0`,
        true,
        NOW,
        path,
      ).action === want,
    );
  }
}

// Execute the whole script too: the URL must reach the decision function and
// the stamp action must preserve the path, other parameters and fragment.
for (const [base, query, hash] of [
  [`http://localhost:7509${APP_PATH}`, '?view=chat', '#message'],
  ['https://app.example/room/42', '?invite=abc', '#msg'],
]) {
  const location = new URL(base + query + hash);
  let replaced;
  location.replace = (url) => {
    replaced = url;
  };
  location.reload = () => {
    throw new Error('first recovery must stamp its start');
  };
  const window = { location };
  window.top = window.self = window;
  const script = src.match(/<script>([\s\S]*?)<\/script>/)[1];
  runInNewContext(script, {
    window,
    location,
    URL,
    URLSearchParams,
    Date: { now: () => NOW },
    setTimeout: (fn) => fn(),
  });
  check(
    `top-level reload stamps _freload and preserves the full shared URL (${replaced})`,
    replaced === `${base}${query}&_freload=${NOW}-0${hash}`,
  );
}
// The stamp must not re-encode the app's own params (review of #5750):
// shell_page forwards them to the app byte for byte, so `%20` must not become
// `+`, `~` must not become `%7E`, and a bare `flag` must not become `flag=`.
// An unparseable stamp already present is replaced, never duplicated (a
// second `_freload` behind a bad first one would never be read: a loop).
for (const [query, want] of [
  ['?sig=a~b&q=x%20y&flag', '?sig=a~b&q=x%20y&flag&_freload=' + NOW + '-0'],
  ['?a=1&_freload=abc&b=2', '?a=1&b=2&_freload=' + NOW + '-0'],
  ['?_fre%6Coad=%E0%A4%A', '?_freload=' + NOW + '-0'],
  ['??a=1&?_freload=x', '??a=1&?_freload=x&_freload=' + NOW + '-0'],
]) {
  const location = new URL(`http://localhost:7509${APP_PATH}${query}`);
  let replaced;
  location.replace = (url) => {
    replaced = url;
  };
  location.reload = () => {
    throw new Error('an unparseable stamp must be replaced, not retried');
  };
  const window = { location };
  window.top = window.self = window;
  runInNewContext(src.match(/<script>([\s\S]*?)<\/script>/)[1], {
    window,
    location,
    URL,
    URLSearchParams,
    Date: { now: () => NOW },
    setTimeout: (fn) => fn(),
  });
  check(
    `stamping ${query} keeps the other params byte for byte (${replaced})`,
    replaced === `${location.origin}${APP_PATH}${want}`,
  );
}
// Giving up runs the whole script too. At top level the spent stamp leaves the
// address bar, so the reload the page asks for starts a new window; the other
// params stay byte for byte. A framed page keeps its URL. Neither navigates, and
// the message shows even if the URL cannot be changed.
{
  // `top` stands for window.top: the page itself unless given.
  const giveUp = (query, { path = '/room/42', top, refuse = false } = {}) => {
    const location = new URL(`https://app.example${path}${query}#msg`);
    const out = { replaced: null, navigated: false, title: {}, msg: {} };
    location.replace = location.reload = () => {
      out.navigated = true;
    };
    const window = { location };
    window.self = window;
    Object.defineProperty(window, 'top', { get: top || (() => window) });
    runInNewContext(src.match(/<script>([\s\S]*?)<\/script>/)[1], {
      window,
      location,
      history: {
        replaceState: (_state, _title, url) => {
          if (refuse) throw new Error('SecurityError');
          out.replaced = url;
        },
      },
      document: { getElementById: (id) => out[id] },
      URL,
      URLSearchParams,
      Date: { now: () => NOW },
      setTimeout: (fn) => fn(),
    });
    out.stopped =
      !out.navigated &&
      out.title.textContent === 'Still connecting…' &&
      /reload this tab/.test(out.msg.textContent);
    return out;
  };
  for (const [query, want] of [
    ['?_freload=1-0', ''],
    ['?sig=a~b&q=x%20y&flag&_freload=1-0', '?sig=a~b&q=x%20y&flag'],
    ['?_fre%6Coad=1-0&a=1&_freload=2-0', '?a=1'],
    ['??a=1&_freload=1-0', '??a=1'],
    ['??_freload=x&_freload=1-0', '??_freload=x'],
  ]) {
    const out = giveUp(query);
    check(
      `giving up on ${query} drops only the stamp and stops (${out.replaced})`,
      out.stopped &&
        out.replaced === `https://app.example/room/42${want}#msg`,
    );
  }
  // The shell's frame always shows a contract path, on every host: only being
  // framed keeps it from going to `/`. If window.top cannot be read, the page
  // must take itself for framed.
  for (const [name, top] of [
    ['a framed page', () => ({})],
    [
      'a page that may not read window.top',
      () => {
        throw new Error('SecurityError');
      },
    ],
  ]) {
    const out = giveUp('?_freload=1-0', { path: APP_PATH, top });
    check(
      `${name} gives up without leaving or touching its URL`,
      out.stopped && out.replaced === null,
    );
  }
  check(
    'giving up still shows the message if replaceState throws',
    giveUp('?_freload=1-0', { refuse: true }).stopped,
  );
}
// dropFreloadPairs is copied into shell_bridge.js (the two assets are served
// separately); the copies must not drift. Compared line by line, trimmed.
{
  const fnText = (text) => {
    const i = text.indexOf('function dropFreloadPairs(');
    const j = text.indexOf(".join('&');", i);
    return i < 0 || j < 0
      ? null
      : text
          .slice(i, j)
          .split('\n')
          .map((l) => l.trim())
          .join('\n');
  };
  const bridge = readFileSync(
    join(here, 'path_handlers/assets/shell_bridge.js'),
    'utf8',
  );
  check(
    'dropFreloadPairs is identical in connecting.html and shell_bridge.js',
    fnText(src) !== null && fnText(src) === fnText(bridge),
  );
}
check(
  'no-JS fallback unchanged: the only meta refresh is the <noscript> dashboard one',
  /<noscript><meta http-equiv="refresh" content="3;url=\/" \/><\/noscript>/.test(
    src,
  ) &&
    (src.match(/<meta\s[^>]*http-equiv=["']refresh["']/gi) || []).length === 1,
);
check(
  'framed, no _freload -> stamp (start a bounded window)',
  connectingRecoveryDecision('', false, NOW, APP_PATH).action === 'stamp',
);

// Recovery marker within the window -> retry in place (top OR framed).
{
  const search = '?_freload=' + (NOW - 1000) + '-1';
  check(
    'top-level recovery within window -> retry (not dashboard: no app-loss)',
    connectingRecoveryDecision(search, true, NOW).action === 'retry',
  );
  check(
    'framed recovery within window -> retry',
    connectingRecoveryDecision(search, false, NOW, APP_PATH).action === 'retry',
  );
}

// Recovery marker PAST the window -> stop looping (bounded).
{
  const search = '?_freload=' + (NOW - WINDOW_MS - 1) + '-1';
  check(
    'top-level app recovery past window -> dashboard (bounded, no forever loop)',
    connectingRecoveryDecision(search, true, NOW, APP_PATH).action ===
      'dashboard',
  );
  check(
    'framed recovery past window -> giveup (stop, show reload-the-tab message)',
    connectingRecoveryDecision(search, false, NOW, APP_PATH).action === 'giveup',
  );
}

// Boundary: exactly at the window edge counts as elapsed (>= RECOVERY_MAX_MS).
{
  const search = '?_freload=' + (NOW - WINDOW_MS) + '-1';
  check(
    'exactly at the window edge is treated as elapsed',
    connectingRecoveryDecision(search, false, NOW, APP_PATH).action === 'giveup',
  );
}

// A future-dated start (backward clock correction) is not treated as a live
// window: it stops rather than looping forever.
{
  const search = '?_freload=' + (NOW + 60000) + '-0';
  check(
    'future-dated recovery start does not loop (framed -> giveup)',
    connectingRecoveryDecision(search, false, NOW, APP_PATH).action === 'giveup',
  );
}

// The bare-timestamp form (no "-count", as a framed stamp writes) also parses.
{
  const search = '?_freload=' + (NOW - 1000);
  check(
    'bare-timestamp _freload within window -> retry',
    connectingRecoveryDecision(search, true, NOW).action === 'retry',
  );
}

// `_freload` mixed with other query params is still recognized.
{
  const search = '?foo=bar&_freload=' + (NOW - 1000) + '-2&baz=1';
  check(
    '_freload among other params is recognized (retry within window)',
    connectingRecoveryDecision(search, true, NOW).action === 'retry',
  );
}

// A malformed escape in the stamp (review of #5750): decodeURIComponent would
// throw inside the retry timer and leave the page on "Connecting" for good.
// Read as an unmarked request instead: an app link stamps and retries.
{
  let d = null;
  let threw = null;
  try {
    d = connectingRecoveryDecision('?_freload=%E0%A4%A', true, NOW, APP_PATH);
  } catch (e) {
    threw = e;
  }
  check(
    `a malformed _freload escape does not throw (${threw})`,
    threw === null && d.action === 'stamp',
  );
}

// An encoded stamp NAME is the same stamp (review of #5750, Codex): the cap
// reads `_fre%6Coad` as `_freload` (URLSearchParams), so the connecting page
// must too — else an expired encoded stamp restarts the recovery window.
check(
  'an expired stamp with a percent-encoded name is the expired stamp',
  connectingRecoveryDecision('?_fre%6Coad=1-3', true, NOW, APP_PATH).action ===
    connectingRecoveryDecision('?_freload=1-3', true, NOW, APP_PATH).action,
);

if (failures > 0) {
  console.error(
    `\nconnecting-recovery: ${checks - failures} passed, ${failures} failed`,
  );
  process.exit(1);
}
console.log(`connecting-recovery: ${checks} passed, 0 failed`);
