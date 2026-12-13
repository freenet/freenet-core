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
} = {}) {
  const posted = [];
  const prompts = [];
  const broker = makeGeoBroker({
    geolocation: geo,
    storage,
    consentKey,
    hosted,
    prompt(offerAlways, decide) {
      prompts.push({ offerAlways, decide });
    },
    post(m) {
      posted.push(m);
    },
  });
  return { broker, posted, prompts, geo, storage };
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
    'app B: nothing stored',
  );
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
  // A bye from some other document does nothing.
  h.broker.onMessage(msg('watch', { id: 3 }));
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'bye' });
  // DOC2 bye is not the current doc (DOC1 re-adopted by the watch).
  check(h.broker.watchCount() === 1, "another document's bye is ignored");
}
{
  // A request pending consent from a replaced document is dropped.
  const h = harness();
  h.broker.onMessage(msg('get', { id: 1 }));
  h.broker.onMessage({ __freenet_geo__: true, doc: DOC2, type: 'hello' });
  h.prompts[0].decide('once');
  check(
    h.geo.gets.length === 0 && h.posted.length === 0,
    'queued request of a replaced document is not served',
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
  // Clearing a request still waiting for consent removes it from the queue.
  const h = harness();
  h.broker.onMessage(msg('watch', { id: 5 }));
  h.broker.onMessage(msg('clear', { id: 5 }));
  h.prompts[0].decide('once');
  check(h.geo.watches.size === 0, 'clear while asking: watch never starts');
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
  for (let i = 20; i <= 24; i++) h.broker.onMessage(msg('get', { id: i }));
  check(h.geo.gets.length === 4, 'at most 4 position requests in flight');
  h.geo.gets[0].ok(POS);
  h.broker.onMessage(msg('get', { id: 30 }));
  check(h.geo.gets.length === 5, 'a finished request frees its slot');
  // A callback firing twice frees only one slot.
  h.geo.gets[1].ok(POS);
  h.geo.gets[1].ok(POS);
  h.broker.onMessage(msg('get', { id: 31 }));
  h.broker.onMessage(msg('get', { id: 32 }));
  check(h.geo.gets.length === 6, 'a double callback does not free two slots');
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
  h.prompts[0].decide('once');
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
