// Executable unit test for `makeGeoBroker` in
// `path_handlers/assets/shell_bridge.js`: the shell side of the geolocation
// proxy that serves `geolocation_shim.js` in the sandboxed app frame.
//
// The broker is extracted verbatim from between its `geo-broker:BEGIN/END`
// markers (the technique shell_bridge_notifications.test.mjs uses) and driven
// with a fake geolocation API, a fake storage and a scripted consent bar. It
// checks the decisions the browser test cannot cover cheaply: per-app consent,
// Deny being remembered, fail-closed storage, stale documents, revocation and
// the request limits.
//
// Run via `npm test` in crates/core/src/server. Node stdlib only. Exits
// non-zero on any failure.

import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const assetPath = join(here, 'path_handlers/assets/shell_bridge.js');
const src = readFileSync(assetPath, 'utf8');

const BEGIN = 'geo-broker:BEGIN';
const END = 'geo-broker:END';
const b = src.indexOf(BEGIN);
const e = src.indexOf(END);
if (b < 0 || e < 0 || e < b) {
  console.error(`FAIL: ${BEGIN}/${END} markers not found in ${assetPath}`);
  process.exit(1);
}
const region = src.slice(b, e);
const fnStart = region.indexOf('function makeGeoBroker(');
if (fnStart < 0) {
  console.error('FAIL: no `function makeGeoBroker(` between the markers.');
  process.exit(1);
}
const makeGeoBroker = new Function(
  `${region.slice(fnStart)}\nreturn makeGeoBroker;`,
)();

let failures = 0;
let checks = 0;
function check(cond, name) {
  checks++;
  if (cond) {
    console.log(`ok - ${name}`);
  } else {
    failures++;
    console.log(`not ok - ${name}`);
  }
}

// --- Fakes ---------------------------------------------------------------

// A real-API stand-in. Records every call and lets the test fire callbacks.
function makeFakeGeo() {
  const geo = {
    gets: [],
    watches: new Map(),
    cleared: [],
    nextId: 100,
    getCurrentPosition(ok, err, options) {
      geo.gets.push({ ok, err, options });
    },
    watchPosition(ok, err, options) {
      const id = geo.nextId++;
      geo.watches.set(id, { ok, err, options });
      return id;
    },
    clearWatch(id) {
      geo.cleared.push(id);
      geo.watches.delete(id);
    },
  };
  return geo;
}

function makeStorage({ throwing = false } = {}) {
  const map = new Map();
  return {
    map,
    get(k) {
      if (throwing) throw new Error('SecurityError');
      return map.has(k) ? map.get(k) : null;
    },
    set(k, v) {
      if (throwing) throw new Error('QuotaExceededError');
      map.set(k, v);
    },
  };
}

// Shared fake clock (ms).
const clock = { t: 1_800_000_000_000 };
const DAY = 24 * 60 * 60 * 1000;

const POS = {
  timestamp: 1700000000000,
  coords: {
    latitude: 51.5,
    longitude: -0.12,
    accuracy: 12,
    altitude: null,
    altitudeAccuracy: null,
    heading: null,
    speed: null,
  },
};

function harness({
  consentKey = 'freenet_geo:AppA',
  hosted = false,
  storage = makeStorage(),
  geo = makeFakeGeo(),
  hello = true,
  now = () => clock.t,
} = {}) {
  const posted = [];
  const prompts = [];
  // Fake timers: the test fires them by hand.
  const timers = new Map();
  let nextTimer = 1;
  const broker = makeGeoBroker({
    geolocation: geo,
    storage,
    consentKey,
    denyKey: consentKey
      ? consentKey.replace('freenet_geo:', 'freenet_geo_deny:')
      : null,
    now,
    hosted,
    prompt(offerAlways, decide) {
      const p = { offerAlways, decide, closed: false };
      prompts.push(p);
      return () => {
        p.closed = true;
      };
    },
    post(m) {
      posted.push(m);
    },
    setTimer(fn, ms) {
      const id = nextTimer++;
      timers.set(id, { fn, ms });
      return id;
    },
    clearTimer(id) {
      timers.delete(id);
    },
  });
  // The shim says hello as soon as it loads, before any request.
  if (hello) broker.onMessage(msg('hello'));
  function fireTimers() {
    const all = [...timers.values()];
    timers.clear();
    all.forEach((t) => t.fn());
  }
  return { broker, posted, prompts, geo, storage, timers, fireTimers };
}

const DOC1 = 'aaaaaaaaaaaaaaaaaaaaaaaa';
const DOC2 = 'bbbbbbbbbbbbbbbbbbbbbbbb';
function msg(type, extra = {}) {
  return { __freenet_geo__: true, doc: DOC1, type, ...extra };
}
function positionsTo(posted, doc) {
  return posted.filter((m) => m.kind === 'position' && m.doc === doc);
}
function errorsTo(posted, doc) {
  return posted.filter((m) => m.kind === 'error' && m.doc === doc);
}

// --- 1. No contract key: never asks, always denies ------------------------
{
  const h = harness({ consentKey: null });
  h.broker.onMessage(msg('hello'));
  h.broker.onMessage(msg('get', { id: 1 }));
  check(h.prompts.length === 0, 'no contract key: no consent bar');
  check(h.geo.gets.length === 0, 'no contract key: real API never called');
  check(
    errorsTo(h.posted, DOC1).length === 1 &&
      h.posted[0].error.code === 1 &&
      h.posted[0].final === true,
    'no contract key: PERMISSION_DENIED',
  );
}

// --- 2. Ask, then Allow once -----------------------------------------------
{
  const h = harness();
  h.broker.onMessage(msg('hello'));
  h.broker.onMessage(msg('get', { id: 1 }));
  h.broker.onMessage(msg('watch', { id: 2 }));
  check(h.prompts.length === 1, 'two requests while asking: one bar');
  check(
    h.geo.gets.length === 0 && h.geo.watches.size === 0,
    'nothing reaches the real API before the user answers',
  );
  check(h.posted.length === 0, 'nothing posted before the user answers');
  check(h.prompts[0].offerAlways === true, 'local node offers "Always"');
  h.prompts[0].decide('once');
  check(
    h.geo.gets.length === 1 && h.geo.watches.size === 1,
    'Allow once: queued get and watch start',
  );
  h.geo.gets[0].ok(POS);
  const w = [...h.geo.watches.values()][0];
  w.ok(POS);
  const got = positionsTo(h.posted, DOC1);
  check(got.length === 2, 'Allow once: both positions delivered');
  check(
    got[0].position.coords.latitude === 51.5 &&
      got[0].position.timestamp === POS.timestamp,
    'position fields copied',
  );
  check(h.storage.map.size === 0, 'Allow once: nothing persisted');
  // Later request on the same page needs no new bar.
  h.broker.onMessage(msg('get', { id: 3 }));
  check(
    h.prompts.length === 1 && h.geo.gets.length === 2,
    'once holds for the page',
  );
  // A new page of the shell (reload) asks again.
  const h2 = harness({ storage: h.storage });
  h2.broker.onMessage(msg('get', { id: 1 }));
  check(h2.prompts.length === 1, 'Allow once does not survive a reload');
}

// --- 3. Deny is remembered: no prompt spam --------------------------------
{
  const h = harness();
  h.broker.onMessage(msg('get', { id: 1 }));
  h.prompts[0].decide('deny');
  check(
    errorsTo(h.posted, DOC1).length === 1 && h.posted[0].error.code === 1,
    'Deny: queued request gets PERMISSION_DENIED',
  );
  for (let i = 2; i < 50; i++) {
    h.broker.onMessage(msg(i % 2 ? 'get' : 'watch', { id: i }));
  }
  check(h.prompts.length === 1, 'Deny: 48 more requests show no new bar');
  check(
    h.geo.gets.length === 0 && h.geo.watches.size === 0,
    'Deny: real API never called',
  );
  check(
    errorsTo(h.posted, DOC1).every((m) => m.error.code === 1),
    'Deny: every later request denied',
  );
  // A new document of the same app in the same shell is still denied.
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'hello' });
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'get', id: 1 });
  check(
    h.prompts.length === 1 && errorsTo(h.posted, DOC2).length === 1,
    'Deny holds across documents in one shell page',
  );
}

// --- 4. Always: persisted, per app ----------------------------------------
{
  const storage = makeStorage();
  const geo = makeFakeGeo(); // shared: the browser grant is per origin
  const a = harness({ storage, geo, consentKey: 'freenet_geo:AppA' });
  a.broker.onMessage(msg('get', { id: 1 }));
  a.prompts[0].decide('always');
  check(
    storage.map.get('freenet_geo:AppA') === 'granted',
    'Always persisted for app A',
  );
  check(geo.gets.length === 1, 'Always: request starts');

  const a2 = harness({ storage, geo, consentKey: 'freenet_geo:AppA' });
  a2.broker.onMessage(msg('get', { id: 1 }));
  check(a2.prompts.length === 0, 'Always: app A reloaded is not asked again');
  check(geo.gets.length === 2, 'Always: app A reloaded gets the real API');

  // App B on the same node origin, same storage, same (already browser-
  // granted) real API: it must get nothing until its OWN bar is answered.
  const before = geo.gets.length;
  const bb = harness({ storage, geo, consentKey: 'freenet_geo:AppB' });
  bb.broker.onMessage(msg('get', { id: 1 }));
  bb.broker.onMessage(msg('watch', { id: 2 }));
  check(bb.prompts.length === 1, "app B is asked despite app A's Always");
  check(
    geo.gets.length === before && bb.posted.length === 0,
    'app B: nothing from the real API before its own answer',
  );
  bb.prompts[0].decide('deny');
  check(
    errorsTo(bb.posted, DOC1).length === 2 &&
      positionsTo(bb.posted, DOC1).length === 0,
    'app B denied: errors only, no position',
  );
  check(
    storage.map.get('freenet_geo:AppB') === undefined,
    'app B: no grant stored',
  );
  check(
    storage.map.get('freenet_geo_deny:AppB') === String(clock.t),
    "app B's Deny is kept",
  );
  const a3 = harness({ storage, geo, consentKey: 'freenet_geo:AppA' });
  a3.broker.onMessage(msg('get', { id: 1 }));
  check(a3.prompts.length === 0, "app B's Deny does not affect app A");
}

// --- 4b. Deny survives a reload, for a day ---------------------------------
{
  const storage = makeStorage();
  const h = harness({ storage });
  h.broker.onMessage(msg('get', { id: 1 }));
  h.prompts[0].decide('deny');
  // The app forces a fresh shell page (reload, or a navigate to its own key
  // under another spelling): no bar, still denied.
  const h2 = harness({ storage });
  h2.broker.onMessage(msg('get', { id: 1 }));
  h2.broker.onMessage(msg('watch', { id: 2 }));
  check(
    h2.prompts.length === 0 &&
      errorsTo(h2.posted, DOC1).length === 2 &&
      errorsTo(h2.posted, DOC1).every((m) => m.error.code === 1),
    'Deny survives a reload: no bar, PERMISSION_DENIED',
  );
  // A day later the app may ask again.
  const later = clock.t + DAY + 1;
  const h3 = harness({ storage, now: () => later });
  h3.broker.onMessage(msg('get', { id: 1 }));
  check(h3.prompts.length === 1, 'a Deny older than a day lets the app ask');
  // Cleared on the permissions page (key removed): asks again.
  storage.map.delete('freenet_geo_deny:AppA');
  const h4 = harness({ storage });
  h4.broker.onMessage(msg('get', { id: 1 }));
  check(h4.prompts.length === 1, 'a cleared Deny lets the app ask');
  // Hosted mode keeps a Deny too, for an hour (no page to clear it from).
  const hs = makeStorage();
  const h5 = harness({ storage: hs, hosted: true });
  h5.broker.onMessage(msg('get', { id: 1 }));
  h5.prompts[0].decide('deny');
  const h6 = harness({ storage: hs, hosted: true });
  h6.broker.onMessage(msg('get', { id: 1 }));
  check(h6.prompts.length === 0, 'hosted: Deny survives a reload');
  const hourLater = clock.t + 60 * 60 * 1000 + 1;
  const h7 = harness({ storage: hs, hosted: true, now: () => hourLater });
  h7.broker.onMessage(msg('get', { id: 1 }));
  check(h7.prompts.length === 1, 'hosted: a Deny lasts an hour, not a day');
}
{
  // Allow in one tab clears a Deny another tab of the app recorded.
  const storage = makeStorage();
  const a = harness({ storage });
  const b = harness({ storage });
  a.broker.onMessage(msg('get', { id: 1 }));
  b.broker.onMessage(msg('get', { id: 1 }));
  a.prompts[0].decide('deny');
  b.prompts[0].decide('always');
  check(
    b.geo.gets.length === 1 &&
      storage.map.get('freenet_geo:AppA') === 'granted',
    "Always in one tab is not overridden by another tab's Deny",
  );
  const c = harness({ storage });
  c.broker.onMessage(msg('get', { id: 1 }));
  check(
    c.prompts.length === 0 && c.geo.gets.length === 1,
    'after Allow, the old Deny no longer applies on reload',
  );
}
{
  // Always chosen in another tab answers this tab's open bar.
  const storage = makeStorage();
  const h = harness({ storage });
  h.broker.onMessage(msg('get', { id: 1 }));
  storage.map.set('freenet_geo:AppA', 'granted');
  h.broker.onStorage('freenet_geo:AppA');
  check(
    h.prompts[0].closed === true && h.geo.gets.length === 1,
    "another tab's Always closes this bar and starts its request",
  );
}
{
  // Clearing the Deny elsewhere lets an open page ask again.
  const storage = makeStorage();
  const h = harness({ storage });
  h.broker.onMessage(msg('get', { id: 1 }));
  h.prompts[0].decide('deny');
  storage.map.delete('freenet_geo_deny:AppA');
  h.broker.onStorage('freenet_geo_deny:AppA');
  h.broker.onMessage(msg('get', { id: 2 }));
  check(
    h.prompts.length === 2,
    'a Deny cleared elsewhere: the open page asks again',
  );
  // A Deny still on record is not undone by an unrelated storage event.
  const h2 = harness({ storage });
  h2.broker.onMessage(msg('get', { id: 1 }));
  h2.prompts[0].decide('deny');
  h2.broker.onStorage('freenet_geo_deny:AppA');
  h2.broker.onMessage(msg('get', { id: 2 }));
  check(h2.prompts.length === 1, 'a Deny still stored keeps the page denied');
}

// --- 5. Hosted mode: no Always, stored grant ignored -----------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage, hosted: true });
  h.broker.onMessage(msg('get', { id: 1 }));
  check(h.prompts.length === 1, 'hosted: a stored grant is ignored');
  check(h.prompts[0].offerAlways === false, 'hosted: "Always" not offered');
  storage.map.clear();
  h.prompts[0].decide('always'); // forged choice: treated as once
  check(storage.map.size === 0, 'hosted: an "always" answer is never stored');
  check(h.geo.gets.length === 1, 'hosted: the answer still allows this page');
}

// --- 6. Storage unavailable (private window): fail closed -----------------
{
  const storage = makeStorage({ throwing: true });
  const h = harness({ storage });
  h.broker.onMessage(msg('get', { id: 1 }));
  check(h.prompts.length === 1, 'throwing storage: still asks');
  h.prompts[0].decide('always');
  check(
    h.geo.gets.length === 1,
    'throwing storage: Always works for this page',
  );
  const h2 = harness({ storage });
  h2.broker.onMessage(msg('get', { id: 1 }));
  check(
    h2.prompts.length === 1 && h2.geo.gets.length === 0,
    'throwing storage: next page asks again (no grant leaked)',
  );
  h2.prompts[0].decide('deny');
  h2.broker.onMessage(msg('get', { id: 2 }));
  check(
    h2.prompts.length === 1 && h2.geo.gets.length === 0,
    'throwing storage: Deny still holds for the page',
  );
}
{
  // Cleared site data: the key is just gone, so the app is asked again.
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  storage.map.clear();
  const h = harness({ storage });
  h.broker.onMessage(msg('get', { id: 1 }));
  check(
    h.prompts.length === 1 && h.geo.gets.length === 0,
    'cleared storage: asks again',
  );
  // A value other than exactly 'granted' is not a grant.
  storage.map.set('freenet_geo:AppA', 'true');
  const h2 = harness({ storage });
  h2.broker.onMessage(msg('get', { id: 1 }));
  check(
    h2.prompts.length === 1,
    "a stored value other than 'granted' is no grant",
  );
}

// --- 7. A new document ends the old one's watches -------------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage(msg('hello'));
  h.broker.onMessage(msg('watch', { id: 1 }));
  h.broker.onMessage(msg('get', { id: 2 }));
  const [realId] = [...h.geo.watches.keys()];
  const oldWatch = h.geo.watches.get(realId);
  const oldGet = h.geo.gets[0];
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'hello' });
  check(h.geo.cleared.includes(realId), 'new document: old watch cleared');
  check(h.broker.watchCount() === 0, 'new document: no watches left');
  oldWatch.ok(POS);
  oldGet.ok(POS);
  check(
    positionsTo(h.posted, DOC1).length === 0 &&
      positionsTo(h.posted, DOC2).length === 0,
    'late callbacks for the old document are dropped',
  );
  // The old document cannot clear or ask once replaced.
  h.broker.onMessage(msg('clear', { id: 1 }));
  check(h.broker.watchCount() === 0, 'stale clear is harmless');
}
{
  // bye stops everything.
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage(msg('watch', { id: 1 }));
  h.broker.onMessage(msg('watch', { id: 2 }));
  h.broker.onMessage(msg('bye'));
  check(
    h.broker.watchCount() === 0 && h.geo.cleared.length === 2,
    'bye: all watches cleared',
  );
  // After bye the document is gone: its later requests are ignored.
  h.broker.onMessage(msg('watch', { id: 3 }));
  check(
    h.broker.watchCount() === 0 && h.posted.length === 0,
    'requests after bye are ignored',
  );
  // A bye from some other document does nothing.
  h.broker.onMessage(msg('hello'));
  h.broker.onMessage(msg('watch', { id: 3 }));
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'bye' });
  check(h.broker.watchCount() === 1, "another document's bye is ignored");
}
{
  // A request pending consent from a replaced document is dropped.
  const h = harness();
  h.broker.onMessage(msg('get', { id: 1 }));
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'hello' });
  check(
    h.prompts[0].closed === true,
    'the bar of a replaced document is removed',
  );
  h.prompts[0].decide('once');
  check(
    h.geo.gets.length === 0 && h.posted.length === 0,
    'queued request of a replaced document is not served',
  );
  // The removed bar granted nothing: the new document is asked afresh.
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'get', id: 1 });
  check(
    h.prompts.length === 2 && h.geo.gets.length === 0,
    "a click on a replaced document's bar grants nothing",
  );
}
{
  // A bar taken away at once (a component mounting twice, a request cleared
  // straight away) does not count against the app.
  const h = harness();
  for (let i = 1; i <= 6; i++) {
    h.broker.onMessage(msg('watch', { id: i }));
    h.broker.onMessage(msg('clear', { id: i }));
  }
  h.broker.onMessage(msg('watch', { id: 9 }));
  check(h.prompts.length === 7, 'quick withdrawals: the app is still asked');
}
{
  // An app that keeps taking the bar away after it could be read stops
  // getting a bar for the page, but is not treated as denied.
  const h = harness();
  const perm = () => {
    h.broker.onMessage(msg('perm', { id: 900 + h.posted.length }));
    return h.posted.filter((m) => m.kind === 'perm').pop().state;
  };
  const slowWithdraw = (id) => {
    h.broker.onMessage(msg('watch', { id }));
    clock.t += 2500;
    h.broker.onMessage(msg('clear', { id }));
  };
  slowWithdraw(1);
  slowWithdraw(2);
  h.broker.onMessage(msg('watch', { id: 3 }));
  check(h.prompts.length === 3, 'two slow withdrawals: the app may ask again');
  clock.t += 2500;
  h.broker.onMessage(msg('clear', { id: 3 }));
  h.broker.onMessage(msg('watch', { id: 4 }));
  check(
    h.prompts.length === 3 &&
      errorsTo(h.posted, DOC1).some((m) => m.id === 4 && m.error.code === 2),
    'a third slow withdrawal: POSITION_UNAVAILABLE, no new bar',
  );
  check(perm() === 'prompt', 'withdrawals do not report denied');
  check(
    !h.storage.map.has('freenet_geo_deny:AppA'),
    'a withdrawn bar is not recorded as a Deny',
  );
  // Always chosen in another tab ends it.
  h.storage.map.set('freenet_geo:AppA', 'granted');
  h.broker.onStorage('freenet_geo:AppA');
  h.broker.onMessage(msg('get', { id: 5 }));
  check(
    h.geo.gets.length === 1,
    "another tab's Always ends the withdrawal block",
  );
  // And it stays ended once that Always is revoked: the app is asked.
  h.storage.map.delete('freenet_geo:AppA');
  h.broker.onStorage('freenet_geo:AppA');
  h.broker.onMessage(msg('get', { id: 6 }));
  check(
    h.prompts.length === 4,
    'after the Always is revoked, the app is asked',
  );
}
{
  // Withdrawals once the bar could have been clicked all count, however
  // soon after that: a show-and-pull loop is not free.
  const h = harness();
  for (let i = 1; i <= 3; i++) {
    h.broker.onMessage(msg('watch', { id: i }));
    clock.t += 700;
    h.broker.onMessage(msg('clear', { id: i }));
  }
  h.broker.onMessage(msg('watch', { id: 4 }));
  check(
    h.prompts.length === 3 &&
      errorsTo(h.posted, DOC1).some((m) => m.id === 4 && m.error.code === 2),
    'three withdrawals of an armed bar: no new bar',
  );
  // An answer in this tab ends it, and the count starts again.
  h.storage.map.set('freenet_geo_deny:AppA', String(clock.t));
  h.broker.onStorage('freenet_geo_deny:AppA');
  h.storage.map.set('freenet_geo_deny:AppA', '');
  h.broker.onStorage('freenet_geo_deny:AppA');
  h.broker.onMessage(msg('watch', { id: 5 }));
  check(h.prompts.length === 4, 'a Deny cleared elsewhere ends the block');
  clock.t += 700;
  h.broker.onMessage(msg('clear', { id: 5 }));
  h.broker.onMessage(msg('watch', { id: 6 }));
  check(h.prompts.length === 5, 'and the withdrawal count starts again');
}
{
  // Bars pulled before they can be clicked are still limited, more loosely:
  // a component mounting twice is fine, an endless loop is not.
  const h = harness();
  for (let i = 1; i <= 8; i++) {
    h.broker.onMessage(msg('watch', { id: i }));
    clock.t += 100;
    h.broker.onMessage(msg('clear', { id: i }));
  }
  h.broker.onMessage(msg('watch', { id: 9 }));
  check(
    h.prompts.length === 8 &&
      errorsTo(h.posted, DOC1).some((m) => m.id === 9 && m.error.code === 2),
    'eight quick withdrawals: no new bar',
  );
  // Not forgotten just short of ten minutes after the last one.
  clock.t += 10 * 60 * 1000 - 200;
  h.broker.onMessage(msg('watch', { id: 10 }));
  check(
    h.prompts.length === 8 &&
      errorsTo(h.posted, DOC1).some((m) => m.id === 10 && m.error.code === 2),
    'just under ten minutes after the last withdrawal: still no bar',
  );
  // Forgotten ten minutes after the last one.
  clock.t += 200;
  h.broker.onMessage(msg('watch', { id: 11 }));
  check(h.prompts.length === 9, 'ten minutes later the app is asked again');
}
{
  // Counts below the limit are forgotten too: two slow withdrawals, a
  // quiet ten minutes, then two more do not throttle.
  const h = harness();
  const slow = (id) => {
    h.broker.onMessage(msg('watch', { id }));
    clock.t += 700;
    h.broker.onMessage(msg('clear', { id }));
  };
  slow(1);
  slow(2);
  clock.t += 10 * 60 * 1000;
  slow(3);
  slow(4);
  h.broker.onMessage(msg('watch', { id: 5 }));
  check(
    h.prompts.length === 5,
    'withdrawals ten minutes apart are not added together',
  );
  // A quick withdrawal in between does not reset the count: the third
  // slow one throttles. (That the ten minutes run from the last withdrawal
  // is checked in the next block.)
  h.broker.onMessage(msg('clear', { id: 5 }));
  slow(6);
  h.broker.onMessage(msg('watch', { id: 7 }));
  check(
    h.prompts.length === 6 &&
      errorsTo(h.posted, DOC1).some((m) => m.id === 7 && m.error.code === 2),
    'a third withdrawal within ten minutes of the last throttles',
  );
}
{
  const h = harness();
  const slow = (id, gap) => {
    h.broker.onMessage(msg('watch', { id }));
    clock.t += 700;
    h.broker.onMessage(msg('clear', { id }));
    clock.t += gap;
  };
  // Each gap is under ten minutes, the whole span is well over.
  slow(1, 9 * 60 * 1000);
  slow(2, 9 * 60 * 1000);
  slow(3, 0);
  h.broker.onMessage(msg('watch', { id: 4 }));
  check(
    h.prompts.length === 3,
    'the ten minutes are measured from the last withdrawal, not the first',
  );
}
{
  // A clock stepping backwards does not keep the app throttled for good.
  const h = harness();
  for (let i = 1; i <= 3; i++) {
    h.broker.onMessage(msg('watch', { id: i }));
    clock.t += 700;
    h.broker.onMessage(msg('clear', { id: i }));
  }
  h.broker.onMessage(msg('watch', { id: 4 }));
  check(h.prompts.length === 3, 'throttled before the clock steps back');
  clock.t -= 20 * 60 * 1000;
  h.broker.onMessage(msg('watch', { id: 5 }));
  check(
    h.prompts.length === 4,
    'a clock stepped back ten minutes or more ends the throttle',
  );
  clock.t += 20 * 60 * 1000;
}
{
  // ...and does not add a withdrawal after the step to the ones before it.
  const h = harness();
  for (let i = 1; i <= 2; i++) {
    h.broker.onMessage(msg('watch', { id: i }));
    clock.t += 700;
    h.broker.onMessage(msg('clear', { id: i }));
  }
  clock.t -= 20 * 60 * 1000;
  h.broker.onMessage(msg('watch', { id: 3 }));
  clock.t += 700;
  h.broker.onMessage(msg('clear', { id: 3 }));
  h.broker.onMessage(msg('watch', { id: 4 }));
  check(
    h.prompts.length === 4,
    'a withdrawal after the clock steps back starts a fresh count',
  );
  clock.t += 20 * 60 * 1000;
}
{
  // An answer in this tab resets the count: after Always is chosen and
  // later revoked, one more withdrawal does not throttle.
  const h = harness();
  for (let i = 1; i <= 2; i++) {
    h.broker.onMessage(msg('watch', { id: i }));
    clock.t += 700;
    h.broker.onMessage(msg('clear', { id: i }));
  }
  h.broker.onMessage(msg('watch', { id: 3 }));
  h.prompts[2].decide('always');
  h.storage.map.set('freenet_geo:AppA', '');
  h.broker.onStorage('freenet_geo:AppA');
  h.broker.onMessage(msg('watch', { id: 4 }));
  clock.t += 700;
  h.broker.onMessage(msg('clear', { id: 4 }));
  h.broker.onMessage(msg('watch', { id: 5 }));
  check(h.prompts.length === 5, 'an answer here resets the withdrawal count');
}
{
  // The quick count is reset by an answer as well.
  const h = harness();
  for (let i = 1; i <= 7; i++) {
    h.broker.onMessage(msg('watch', { id: i }));
    clock.t += 100;
    h.broker.onMessage(msg('clear', { id: i }));
  }
  h.broker.onMessage(msg('watch', { id: 8 }));
  h.prompts[7].decide('always');
  h.storage.map.set('freenet_geo:AppA', '');
  h.broker.onStorage('freenet_geo:AppA');
  h.broker.onMessage(msg('watch', { id: 9 }));
  clock.t += 100;
  h.broker.onMessage(msg('clear', { id: 9 }));
  h.broker.onMessage(msg('watch', { id: 10 }));
  check(h.prompts.length === 10, 'an answer resets the quick withdrawal count');
}
{
  // Another tab's Always resets the count too.
  const h = harness();
  for (let i = 1; i <= 2; i++) {
    h.broker.onMessage(msg('watch', { id: i }));
    clock.t += 700;
    h.broker.onMessage(msg('clear', { id: i }));
  }
  h.storage.map.set('freenet_geo:AppA', 'granted');
  h.broker.onStorage('freenet_geo:AppA');
  h.storage.map.set('freenet_geo:AppA', '');
  h.broker.onStorage('freenet_geo:AppA');
  h.broker.onMessage(msg('watch', { id: 3 }));
  clock.t += 700;
  h.broker.onMessage(msg('clear', { id: 3 }));
  h.broker.onMessage(msg('watch', { id: 4 }));
  check(h.prompts.length === 4, "another tab's Always resets the count");
}
{
  // Another tab's Deny that removes a stored Always leaves this tab's own
  // "Allow while this tab is open" in place; a revocation does not.
  const storage = makeStorage();
  const a = harness({ storage });
  a.broker.onMessage(msg('watch', { id: 1 }));
  a.prompts[0].decide('once');
  storage.map.set('freenet_geo_deny:AppA', String(clock.t));
  storage.map.set('freenet_geo:AppA', '');
  a.broker.onStorage('freenet_geo:AppA');
  check(
    a.geo.watches.size === 1,
    "another tab's Deny clearing Always: watch kept",
  );
  storage.map.set('freenet_geo_deny:AppA', '');
  a.broker.onStorage('freenet_geo:AppA');
  check(a.geo.watches.size === 0, 'a revocation still stops it');
}
{
  // Deny in another tab does not take back this tab's "Allow while this
  // tab is open", and answers this tab's open bar.
  const storage = makeStorage();
  const a = harness({ storage });
  a.broker.onMessage(msg('watch', { id: 1 }));
  a.prompts[0].decide('once');
  const b = harness({ storage });
  b.broker.onMessage(msg('get', { id: 1 }));
  b.prompts[0].decide('deny');
  a.broker.onStorage('freenet_geo_deny:AppA');
  a.broker.onMessage(msg('get', { id: 2 }));
  check(
    a.geo.gets.length === 1 && a.geo.watches.size === 1,
    "another tab's Deny leaves this tab's Allow in place",
  );
  const c = harness({ storage: makeStorage() });
  c.broker.onMessage(msg('get', { id: 1 }));
  const stamp = String(clock.t);
  c.storage.map.set('freenet_geo_deny:AppA', stamp);
  clock.t += 5;
  c.broker.onStorage('freenet_geo_deny:AppA');
  check(
    c.prompts[0].closed === true &&
      errorsTo(c.posted, DOC1).some((m) => m.id === 1 && m.error.code === 1),
    "another tab's Deny answers this tab's open bar",
  );
  check(
    c.storage.map.get('freenet_geo_deny:AppA') === stamp,
    "answering with another tab's Deny does not restamp it",
  );
}
{
  // Deny also removes an Always stored earlier by another tab.
  const storage = makeStorage();
  const h = harness({ storage });
  h.broker.onMessage(msg('get', { id: 1 }));
  storage.map.set('freenet_geo:AppA', 'granted');
  h.prompts[0].decide('deny');
  check(
    storage.map.get('freenet_geo:AppA') === '',
    'Deny clears a stored Always',
  );
}
{
  // A replaced document's requests still waiting on the real API do not
  // hold the new document's slots, but all of them are capped.
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  for (let i = 1; i <= 16; i++) h.broker.onMessage(msg('get', { id: i }));
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'hello' });
  const d2 = (type, extra) => ({
    __freenet_geo__: true,
    doc: DOC2,
    type,
    ...extra,
  });
  h.broker.onMessage(d2('get', { id: 1 }));
  check(
    h.geo.gets.length === 17 && errorsTo(h.posted, DOC2).length === 0,
    "a new document is not refused for its predecessor's requests",
  );
  for (let i = 2; i <= 60; i++) h.broker.onMessage(d2('get', { id: i }));
  check(h.geo.gets.length === 32, 'per-document cap still 16');
  const docs = ['c', 'd', 'e', 'f'].map((ch) => ch.repeat(24));
  docs.forEach((d) => {
    h.broker.onMessage({ __freenet_geo__: true, doc: d, type: 'hello' });
    for (let i = 1; i <= 16; i++) {
      h.broker.onMessage({ __freenet_geo__: true, doc: d, type: 'get', id: i });
    }
  });
  check(h.geo.gets.length === 64, 'all documents together: capped at 64');
}
{
  // bye while the bar is open removes the bar too.
  const h = harness();
  h.broker.onMessage(msg('get', { id: 1 }));
  h.broker.onMessage(msg('bye'));
  check(h.prompts[0].closed === true, 'bye removes an open bar');
}
{
  // A late message from a replaced document cannot take the frame back.
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'hello' });
  h.broker.onMessage({
    __freenet_geo__: true,
    doc: DOC2,
    type: 'watch',
    id: 1,
  });
  h.broker.onMessage(msg('get', { id: 1 }));
  h.broker.onMessage(msg('watch', { id: 2 }));
  check(
    h.broker.watchCount() === 1 && h.geo.gets.length === 0,
    "a stale document's requests do not stop its successor's watch",
  );
}

// --- 8. clearWatch --------------------------------------------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage(msg('watch', { id: 5 }));
  const [realId] = [...h.geo.watches.keys()];
  const w = h.geo.watches.get(realId);
  h.broker.onMessage(msg('clear', { id: 5 }));
  check(h.geo.cleared.includes(realId), 'clear: real watch cleared');
  w.ok(POS);
  check(
    positionsTo(h.posted, DOC1).length === 0,
    'clear: no position afterwards',
  );
}
{
  // Clearing a request still waiting for consent removes it from the queue,
  // and with nothing left waiting the bar goes too.
  const h = harness();
  h.broker.onMessage(msg('watch', { id: 5 }));
  h.broker.onMessage(msg('clear', { id: 5 }));
  check(h.prompts[0].closed === true, 'clear while asking: bar removed');
  h.prompts[0].decide('always');
  check(
    h.geo.watches.size === 0 && h.storage.map.size === 0,
    'clear while asking: a late click grants nothing',
  );
  // With another request still waiting, the bar stays.
  const h2 = harness();
  h2.broker.onMessage(msg('watch', { id: 5 }));
  h2.broker.onMessage(msg('get', { id: 6 }));
  h2.broker.onMessage(msg('clear', { id: 5 }));
  check(h2.prompts[0].closed === false, 'clear of one of two: bar stays');
}

// --- 9. Revocation from another tab ---------------------------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage(msg('watch', { id: 1 }));
  const [realId] = [...h.geo.watches.keys()];
  const w = h.geo.watches.get(realId);
  storage.map.delete('freenet_geo:AppA');
  h.broker.onStorage('freenet_geo:AppA');
  check(h.geo.cleared.includes(realId), 'revoke: watch stopped at once');
  check(
    errorsTo(h.posted, DOC1).some((m) => m.error.code === 1 && m.final),
    'revoke: app told PERMISSION_DENIED',
  );
  w.ok(POS);
  check(
    positionsTo(h.posted, DOC1).length === 0,
    'revoke: no position afterwards',
  );
  h.broker.onMessage(msg('get', { id: 2 }));
  check(h.prompts.length === 1, 'revoke: next request asks again');
}
{
  // Another app's key changing does nothing; clear() (key null) revokes.
  const storage = makeStorage();
  const h = harness({ storage });
  h.broker.onMessage(msg('get', { id: 1 }));
  h.prompts[0].decide('once');
  h.broker.onMessage(msg('watch', { id: 2 }));
  h.broker.onStorage('freenet_geo:AppB');
  check(h.broker.watchCount() === 1, "another app's revocation is ignored");
  h.broker.onStorage(null);
  check(
    h.broker.watchCount() === 0,
    'clearing site data stops an Allow once too',
  );
}
{
  // A watch callback after revocation that the storage event missed.
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage(msg('watch', { id: 1 }));
  const [realId] = [...h.geo.watches.keys()];
  const w = h.geo.watches.get(realId);
  storage.map.delete('freenet_geo:AppA');
  w.ok(POS);
  check(
    positionsTo(h.posted, DOC1).length === 0 && h.geo.cleared.includes(realId),
    'position after a missed revocation is dropped and the watch stopped',
  );
}

// --- 10. Limits ------------------------------------------------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  for (let i = 1; i <= 9; i++) h.broker.onMessage(msg('watch', { id: i }));
  check(h.geo.watches.size === 8, 'at most 8 watches');
  check(
    errorsTo(h.posted, DOC1).length === 1 &&
      errorsTo(h.posted, DOC1)[0].id === 9,
    'the 9th watch gets an error',
  );
  for (let i = 20; i <= 36; i++) h.broker.onMessage(msg('get', { id: i }));
  check(h.geo.gets.length === 16, 'at most 16 position requests in flight');
  check(
    errorsTo(h.posted, DOC1).some((m) => m.id === 36),
    'the 17th request in flight gets an error',
  );
  h.geo.gets[0].ok(POS);
  h.broker.onMessage(msg('get', { id: 40 }));
  check(h.geo.gets.length === 17, 'a finished request frees its slot');
  // A callback firing twice frees only one slot.
  h.geo.gets[1].ok(POS);
  h.geo.gets[1].ok(POS);
  h.broker.onMessage(msg('get', { id: 41 }));
  h.broker.onMessage(msg('get', { id: 42 }));
  check(h.geo.gets.length === 18, 'a double callback does not free two slots');
  // Repeating a watch id does not start a second real watch.
  h.broker.onMessage(msg('clear', { id: 1 }));
  h.broker.onMessage(msg('watch', { id: 2 }));
  check(h.broker.watchCount() === 7, 'a duplicate watch id is ignored');
}
{
  const h = harness();
  for (let i = 1; i <= 17; i++) h.broker.onMessage(msg('get', { id: i }));
  check(h.prompts.length === 1, 'queue overflow: still one bar');
  check(
    errorsTo(h.posted, DOC1).length === 1 &&
      errorsTo(h.posted, DOC1)[0].id === 17,
    'at most 16 requests wait for consent',
  );
  // Every request held behind the bar starts when the user allows.
  h.prompts[0].decide('once');
  check(
    h.geo.gets.length === 16 && errorsTo(h.posted, DOC1).length === 1,
    'Allow starts all 16 queued requests',
  );
}

// --- 10b. A request the real API never answers ------------------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  for (let i = 1; i <= 16; i++) h.broker.onMessage(msg('get', { id: i }));
  check(h.timers.size === 16, 'every request has a shell-side deadline');
  check(
    [...h.timers.values()].every((t) => t.ms === 600000 + 1000),
    'no timeout given: the deadline is the 10-minute cap',
  );
  h.fireTimers();
  const errs = errorsTo(h.posted, DOC1);
  check(
    errs.length === 16 && errs.every((m) => m.error.code === 3 && m.final),
    'an unanswered request ends in TIMEOUT',
  );
  h.broker.onMessage(msg('get', { id: 20 }));
  check(
    h.geo.gets.length === 17,
    'unanswered requests do not use up the limit',
  );
  // A late answer from the real API after the deadline is dropped.
  h.geo.gets[0].ok(POS);
  check(positionsTo(h.posted, DOC1).length === 0, 'a late answer is dropped');
}
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage(msg('get', { id: 1, options: { timeout: 5000 } }));
  // The app's timeout goes to the real API, which applies it without
  // counting the browser's own prompt; the shell's deadline is the cap.
  check(
    [...h.timers.values()][0].ms === 600000 + 1000 &&
      h.geo.gets[0].options.timeout === 5000,
    "the app's timeout goes to the real API; the shell's deadline is the cap",
  );
  h.geo.gets[0].ok(POS);
  check(h.timers.size === 0, 'an answered request cancels its deadline');
}

// --- 10c. A get in flight when consent is revoked ---------------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage(msg('get', { id: 1 }));
  storage.map.delete('freenet_geo:AppA');
  h.broker.onStorage('freenet_geo:AppA');
  h.geo.gets[0].ok(POS);
  check(
    positionsTo(h.posted, DOC1).length === 0 &&
      errorsTo(h.posted, DOC1).some((m) => m.id === 1 && m.error.code === 1),
    'revoked while in flight: PERMISSION_DENIED, not silence',
  );
}

// --- 10d. navigator.permissions.query ----------------------------------------
{
  const storage = makeStorage();
  const h = harness({ storage });
  const perm = () =>
    h.posted.filter((m) => m.kind === 'perm').map((m) => m.state);
  h.broker.onMessage(msg('perm', { id: 1 }));
  h.broker.onMessage(msg('get', { id: 2 }));
  h.prompts[0].decide('deny');
  h.broker.onMessage(msg('perm', { id: 3 }));
  check(
    perm().join() === 'prompt,denied',
    'permission state: prompt before asking, denied after Deny',
  );
  check(h.prompts.length === 1, 'a permission query never shows the bar');
  const granted = makeStorage();
  granted.map.set('freenet_geo:AppA', 'granted');
  const h2 = harness({ storage: granted });
  h2.broker.onMessage(msg('perm', { id: 1 }));
  check(
    h2.posted.some((m) => m.kind === 'perm' && m.state === 'granted'),
    'permission state: granted with Always',
  );
  // A query from a document not yet adopted still settles.
  const hq = harness({ hello: false });
  hq.broker.onMessage(msg('perm', { id: 1 }));
  check(
    hq.posted.some((m) => m.kind === 'perm' && m.state === 'prompt'),
    'permission query before hello: answered',
  );
  const h3 = harness({ geo: null });
  h3.broker.onMessage(msg('perm', { id: 1 }));
  check(
    h3.posted.some((m) => m.kind === 'perm' && m.state === 'denied'),
    'permission state: denied with no real API',
  );
}

// --- 11. Malformed messages are ignored ------------------------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  const bad = [
    null,
    { type: 'get', id: 1 },
    { doc: 'short', type: 'get', id: 1 },
    { doc: 'x'.repeat(65), type: 'get', id: 1 },
    { doc: DOC1 + '/', type: 'get', id: 1 },
    { doc: 42, type: 'get', id: 1 },
    { doc: DOC1, type: 'get', id: 0 },
    { doc: DOC1, type: 'get', id: 1.5 },
    { doc: DOC1, type: 'get', id: '1' },
    { doc: DOC1, type: 'get', id: 1e10 },
    { doc: DOC1, type: 'get', id: NaN },
    { doc: DOC1, type: 'steal', id: 1 },
  ];
  bad.forEach((m) => h.broker.onMessage(m));
  check(
    h.geo.gets.length === 0 &&
      h.geo.watches.size === 0 &&
      h.posted.length === 0,
    'malformed messages do nothing',
  );
}

// --- 12. Options are sanitized ----------------------------------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage(
    msg('get', {
      id: 1,
      options: {
        enableHighAccuracy: 'yes',
        timeout: 1e12,
        maximumAge: -1,
        extra: 'x',
      },
    }),
  );
  const o = h.geo.gets[0].options;
  check(
    o.enableHighAccuracy === undefined &&
      o.timeout === 600000 &&
      o.maximumAge === undefined &&
      o.extra === undefined,
    'options: junk dropped, timeout capped',
  );
}

// --- 13. Errors from the real API -------------------------------------------
{
  const storage = makeStorage();
  storage.map.set('freenet_geo:AppA', 'granted');
  const h = harness({ storage });
  h.broker.onMessage(msg('watch', { id: 1 }));
  const [realId] = [...h.geo.watches.keys()];
  const w = h.geo.watches.get(realId);
  w.err({ code: 3 });
  check(
    h.broker.watchCount() === 1 && errorsTo(h.posted, DOC1)[0].final === false,
    'TIMEOUT keeps the watch',
  );
  w.err({ code: 1 });
  check(
    h.broker.watchCount() === 0 && errorsTo(h.posted, DOC1)[1].final === true,
    "the browser's own PERMISSION_DENIED ends the watch",
  );
}
{
  // No geolocation API at all (e.g. an insecure http origin on the LAN).
  const h = harness({ geo: null });
  h.broker.onMessage(msg('get', { id: 1 }));
  check(h.prompts.length === 0, 'no real API: the user is not asked');
  check(
    errorsTo(h.posted, DOC1).length === 1 && h.posted[0].error.code === 2,
    'no real API: POSITION_UNAVAILABLE',
  );
}
{
  // A bar answered twice (or after the broker moved on) counts once.
  const h = harness();
  h.broker.onMessage(msg('get', { id: 1 }));
  const decide = h.prompts[0].decide;
  decide('deny');
  decide('once');
  h.broker.onMessage(msg('get', { id: 2 }));
  check(
    h.geo.gets.length === 0,
    'a second answer to a closed bar cannot turn Deny into Allow',
  );
}

console.log(`\n${checks - failures}/${checks} checks passed`);
if (failures) process.exit(1);
