// Node unit test for `notify_sw.js`'s `pickNotifyClient` client-selection
// helper — extracted verbatim between its `notify-pick-client:BEGIN`/`:END`
// markers (same technique as shell_bridge_notifications.test.mjs). This is the
// notification-click routing that keeps a click for one contract from focusing
// or leaking its room tag into another contract's tab. The last section runs the
// whole worker in a `node:vm` context and drives its real click handler.

import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const assetPath = join(here, 'path_handlers/assets/notify_sw.js');
const src = readFileSync(assetPath, 'utf8');

const BEGIN = 'notify-pick-client:BEGIN';
const END = 'notify-pick-client:END';
const b = src.indexOf(BEGIN);
const e = src.indexOf(END);
if (b < 0 || e < 0) {
  console.error(
    `FAIL: could not find ${BEGIN}/${END} markers in ${assetPath}. The ` +
      'pickNotifyClient helper must stay bracketed by those markers so this ' +
      'test can extract and verify it.',
  );
  process.exit(1);
}
// Slice from the first `function` keyword (the BEGIN marker sits inside a `//`
// comment, so slicing from it would start the region mid-comment-line). The
// region holds both `contractPrefixOf` and `pickNotifyClient`.
const fnStart = src.indexOf('function contractPrefixOf(', b);
if (fnStart < 0 || fnStart > e) {
  console.error('FAIL: no `function contractPrefixOf(` between the markers.');
  process.exit(1);
}
const region = src.slice(fnStart, e);
if (!region.includes('function pickNotifyClient(')) {
  console.error('FAIL: no `function pickNotifyClient(` between the markers.');
  process.exit(1);
}
// eslint-disable-next-line no-new-func
const { contractPrefixOf, pickNotifyClient } = new Function(
  region + '\nreturn { contractPrefixOf: contractPrefixOf, pickNotifyClient: pickNotifyClient };',
)();

let failures = 0;
function check(name, cond) {
  if (cond) {
    console.log(`  ok   ${name}`);
  } else {
    console.error(`  FAIL ${name}`);
    failures++;
  }
}

// contractPrefixOf: derives the FIRST (leftmost) contract segment, so a crafted
// subpath can't move a contract's identity, and non-contract URLs -> null.
check(
  'contractPrefixOf extracts the v1 prefix',
  contractPrefixOf('https://gw.example/v1/contract/web/AAA/x') ===
    '/v1/contract/web/AAA/',
);
check(
  'contractPrefixOf extracts the v2 prefix (ignoring hash)',
  contractPrefixOf('https://gw.example/v2/contract/web/BBB/#room') ===
    '/v2/contract/web/BBB/',
);
check(
  'contractPrefixOf takes the LEFTMOST segment of a crafted subpath',
  contractPrefixOf('https://gw.example/v1/contract/web/BBB/v1/contract/web/AAA/') ===
    '/v1/contract/web/BBB/',
);
check(
  'contractPrefixOf -> null for a non-contract URL',
  contractPrefixOf('https://gw.example/') === null,
);
check(
  'contractPrefixOf -> null for a non-string',
  contractPrefixOf(null) === null,
);

const a = { url: 'https://gw.example/v1/contract/web/AAA/' };
const b2 = { url: 'https://gw.example/v2/contract/web/BBB/#room' };
const dash = { url: 'https://gw.example/' };

// Picks the window on the originating contract's path — even when other
// contract windows and the dashboard are open, and regardless of order.
check(
  'picks the matching v1 contract window',
  pickNotifyClient([dash, b2, a], '/v1/contract/web/AAA/') === a,
);
check(
  'picks the matching v2 contract window (with a hash on the url)',
  pickNotifyClient([a, b2], '/v2/contract/web/BBB/') === b2,
);

// Never routes to a DIFFERENT contract or the dashboard: returns null so the
// caller opens a fresh window instead of leaking the tag to an unrelated tab.
check(
  'no matching window -> null (must not leak to another contract)',
  pickNotifyClient([dash, b2], '/v1/contract/web/AAA/') === null,
);
check(
  'dashboard-only -> null (a contract click never lands on the gateway home)',
  pickNotifyClient([dash], '/v1/contract/web/AAA/') === null,
);
check(
  'empty client list -> null',
  pickNotifyClient([], '/v1/contract/web/AAA/') === null,
);
check('null prefix -> null', pickNotifyClient([a, b2], null) === null);

// A crafted same-contract subpath that merely CONTAINS another contract's
// segment must NOT be mistaken for it (substring-match bypass; a malicious BBB
// app can reach such a URL via the shell navigation proxy). Anchored equality
// on the FIRST contract segment defeats it.
const bbbSpoof = {
  url: 'https://gw.example/v1/contract/web/BBB/v1/contract/web/AAA/',
};
check(
  'crafted subpath containing another contract segment does NOT match it',
  pickNotifyClient([bbbSpoof], '/v1/contract/web/AAA/') === null,
);
check(
  'the spoof window still matches its OWN contract (BBB)',
  pickNotifyClient([bbbSpoof], '/v1/contract/web/BBB/') === bbbSpoof,
);
// Defensive: a client with no url string must not throw or match.
check(
  'client without a url string is skipped',
  pickNotifyClient([{}, a], '/v1/contract/web/AAA/') === a,
);

// --- The real notificationclick handler ------------------------------------
// Runs the worker source as shipped with a fake `self`, clicks a notification
// carrying `data`, and reports what happened to the open windows.
async function click(data, urls) {
  const handlers = {};
  const opened = [];
  const windows = urls.map((url) => ({
    url,
    focused: 0,
    messages: [],
    focus() {
      this.focused++;
    },
    postMessage(m) {
      this.messages.push(m);
    },
  }));
  const self = {
    addEventListener: (type, fn) => (handlers[type] = fn),
    skipWaiting() {},
    clients: {
      claim: () => Promise.resolve(),
      matchAll: () => Promise.resolve(windows),
      openWindow: (url) => {
        opened.push(url);
        return Promise.resolve(null);
      },
    },
  };
  vm.runInNewContext(src, { self });
  let pending;
  let closed = 0;
  handlers.notificationclick({
    notification: { data, close: () => closed++ },
    waitUntil: (p) => (pending = p),
  });
  await pending;
  // Indexes of the windows that got the click: focused once AND messaged once.
  const hit = [];
  windows.forEach((w, i) => {
    if (w.focused === 1 && w.messages.length === 1) hit.push(i);
    else if (w.focused || w.messages.length) hit.push(`partial:${i}`);
  });
  return { opened, windows, closed, hit: hit.join() };
}

const SITE = 'https://app.example';
const clean = (path) => ({
  fnTag: 'room-1',
  fnUrl: `${SITE}${path}`,
  fnCleanUrls: true,
});

{
  const r = await click(clean('/'), [`${SITE}/`]);
  check(
    'custom domain: the open tab is focused and gets the tag, no new window',
    r.hit === '0' &&
      r.opened.length === 0 &&
      r.closed === 1 &&
      r.windows[0].messages[0].__freenet_notify_click__ === true &&
      r.windows[0].messages[0].tag === 'room-1',
  );
}
{
  const r = await click(clean('/about'), [`${SITE}/page2.html?room=x#y`]);
  check(
    'custom domain: a tab that moved to another page of the app still matches',
    r.hit === '0' && r.opened.length === 0,
  );
}
{
  // The node serves the mapped contract under its full prefix there too.
  const r = await click(clean('/'), [`${SITE}/v1/contract/web/AAA/`]);
  check(
    'custom domain: a tab at the full contract path matches',
    r.hit === '0' && r.opened.length === 0,
  );
}
{
  const r = await click(
    { ...clean('/v1/contract/web/AAA/'), fnTag: null },
    [`${SITE}/about`],
  );
  check(
    'custom domain: a notification from the full contract path finds a clean tab',
    r.hit === '0' && r.opened.length === 0,
  );
}
{
  const r = await click(clean('/about'), [`${SITE}/permission/abc`]);
  check(
    'custom domain: a permission page never gets the click',
    r.hit === '' && r.opened.join() === `${SITE}/about`,
  );
}
{
  const r = await click(clean('/'), [
    `${SITE}/permission/abc`,
    `${SITE}/docs/permission/?next=/permission/x`,
  ]);
  check(
    'custom domain: only a leading /permission/ path is excluded',
    r.hit === '1' && r.opened.length === 0,
  );
}
{
  const r = await click(clean('/about'), []);
  check(
    'custom domain: no open tab -> a new window on the same page',
    r.opened.join() === `${SITE}/about`,
  );
}
// On a node's own origin many apps and the dashboard share the origin, so a
// URL with no contract prefix must never be matched there. Only an explicit
// `true` from the shell turns the custom-domain rule on.
for (const flag of [undefined, false, 'true', 1]) {
  const r = await click(
    { fnTag: 't', fnUrl: 'https://gw.example/', fnCleanUrls: flag },
    ['https://gw.example/', 'https://gw.example/v1/contract/web/BBB/'],
  );
  check(
    `node origin: a prefix-less URL matches nothing (flag ${JSON.stringify(flag)})`,
    r.hit === '' && r.opened.join() === 'https://gw.example/',
  );
}
{
  const r = await click(
    {
      fnTag: 't',
      fnUrl: 'https://gw.example/v1/contract/web/AAA/',
      fnCleanUrls: false,
    },
    [
      'https://gw.example/',
      'https://gw.example/v1/contract/web/BBB/',
      'https://gw.example/v1/contract/web/AAA/x',
    ],
  );
  check(
    "node origin: the click goes to the notifying contract's tab only",
    r.hit === '2' && r.opened.length === 0,
  );
}
{
  const r = await click(null, ['https://gw.example/']);
  check(
    'a notification without data opens the origin root',
    r.hit === '' && r.opened.join() === '/',
  );
}

if (failures) {
  console.error(`notify-sw: ${failures} check(s) failed`);
  process.exit(1);
}
console.log('notify-sw: all checks passed');
