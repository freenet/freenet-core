// Executable unit test for the hosted identity handoff scripts
// (path_handlers/assets/identity_handoff_receiver.js and
// identity_handoff_source.js; see server/identity_handoff.rs).
//
// Two layers:
//   1. the pure helpers between the `identity-handoff:BEGIN/END` and
//      `identity-handoff-source:BEGIN/END` markers, extracted verbatim;
//   2. the whole of each script run against small fakes of `window`,
//      `localStorage`, `document`, `location` and timers, so the gates around
//      the helpers (which frame, which origin, never overwrite, run once) are
//      exercised as they are wired, not only as helpers.
// The real browser behaviour (storage partitioning, CSP frame-ancestors) is
// covered by tests/playwright/tests/identity-handoff.spec.ts.
//
// Run via `npm test` in crates/core/src/server. Exits non-zero on failure.

import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const receiverSrc = readFileSync(
  join(here, 'path_handlers/assets/identity_handoff_receiver.js'),
  'utf8',
);
const sourceSrc = readFileSync(
  join(here, 'path_handlers/assets/identity_handoff_source.js'),
  'utf8',
);
const hostedBarSrc = readFileSync(
  join(here, 'path_handlers/assets/hosted_bar.js'),
  'utf8',
);

let failures = 0;
function check(name, cond) {
  if (cond) {
    console.log(`  ok   ${name}`);
  } else {
    console.error(`  FAIL ${name}`);
    failures++;
  }
}

function region(src, begin, end, firstFn) {
  const b = src.indexOf(begin);
  const e = src.indexOf(end);
  if (b < 0 || e < 0 || e < b) {
    console.error(`FAIL: markers ${begin}/${end} not found`);
    process.exit(1);
  }
  return src.slice(src.indexOf(firstFn, b), e);
}

const SOURCE = 'https://try.example.test';
const WEB = 'https://web.example.test';
const TOKEN = '5Hb8vGJ1rQ2kz7mN9pXwYtLcA3dFeR6sUjKhVgB4nCo';

// --- 1. Pure helpers ------------------------------------------------------

const recv = new Function(
  `${region(receiverSrc, 'identity-handoff:BEGIN', 'identity-handoff:END', 'function isPlausibleToken(')}
return { isPlausibleToken, classifyReply };`,
)();
const srcHelpers = new Function(
  `${region(sourceSrc, 'identity-handoff-source:BEGIN', 'identity-handoff-source:END', 'function isPlausibleToken(')}
return { isPlausibleToken, handoffReply };`,
)();

console.log('helpers');
for (const [name, fn] of [
  ['receiver', recv.isPlausibleToken],
  ['source', srcHelpers.isPlausibleToken],
]) {
  check(`${name}: base58 key accepted`, fn(TOKEN));
  check(`${name}: hex key accepted`, fn('ab'.repeat(32)));
  check(`${name}: empty refused`, !fn(''));
  check(`${name}: null refused`, !fn(null));
  check(`${name}: number refused`, !fn(42));
  check(`${name}: space refused`, !fn('abc def'));
  check(`${name}: newline refused`, !fn('abc\n'));
  check(`${name}: non-ASCII refused`, !fn('abcé'));
  check(`${name}: 1024 chars accepted`, fn('a'.repeat(1024)));
  check(`${name}: 1025 chars refused`, !fn('a'.repeat(1025)));
}

const reply = { type: 'freenet-identity-handoff', token: TOKEN };
check(
  'reply from the frame on the source origin is accepted',
  recv.classifyReply(reply, SOURCE, true, SOURCE) === TOKEN,
);
check(
  'reply from another origin is ignored',
  recv.classifyReply(reply, 'https://evil.example.test', true, SOURCE) ===
    undefined,
);
check(
  'reply from another window is ignored',
  recv.classifyReply(reply, SOURCE, false, SOURCE) === undefined,
);
check(
  'a message of another type is ignored',
  recv.classifyReply({ type: 'x', token: TOKEN }, SOURCE, true, SOURCE) ===
    undefined,
);
check(
  'a reply without a key yields null (stop waiting)',
  recv.classifyReply(
    { type: 'freenet-identity-handoff', token: null },
    SOURCE,
    true,
    SOURCE,
  ) === null,
);
check(
  'string data is ignored',
  recv.classifyReply('freenet-identity-handoff', SOURCE, true, SOURCE) ===
    undefined,
);

const req = { type: 'freenet-identity-handoff-request' };
let reads = 0;
const read = () => {
  reads++;
  return TOKEN;
};
const good = srcHelpers.handoffReply(req, WEB, true, [WEB], read);
check(
  'allowlisted parent gets the key',
  good && good.type === 'freenet-identity-handoff' && good.token === TOKEN,
);
reads = 0;
check(
  'non-allowlisted origin gets nothing, storage untouched',
  srcHelpers.handoffReply(
    req,
    'https://evil.example.test',
    true,
    [WEB],
    read,
  ) === null && reads === 0,
);
check(
  'prefix of an allowlisted origin gets nothing',
  srcHelpers.handoffReply(req, 'https://web.example.tes', true, [WEB], read) ===
    null,
);
check(
  'opaque origin "null" gets nothing',
  srcHelpers.handoffReply(req, 'null', true, ['null'].slice(1), read) === null,
);
check(
  'a window other than the parent gets nothing',
  srcHelpers.handoffReply(req, WEB, false, [WEB], read) === null && reads === 0,
);
check(
  'a message of another type gets nothing',
  srcHelpers.handoffReply({ type: 'x' }, WEB, true, [WEB], read) === null,
);
const none = srcHelpers.handoffReply(req, WEB, true, [WEB], () => null);
check('no stored key answers token null', none && none.token === null);
const junk = srcHelpers.handoffReply(req, WEB, true, [WEB], () => 'a b');
check(
  'an implausible stored key answers token null',
  junk && junk.token === null,
);

// --- 2. Whole receiver script against fakes ------------------------------

function makeStorage(initial) {
  const m = new Map(Object.entries(initial || {}));
  return {
    getItem: (k) => (m.has(k) ? m.get(k) : null),
    setItem: (k, v) => m.set(k, String(v)),
    removeItem: (k) => m.delete(k),
    map: m,
  };
}

function runReceiver({ origin = WEB, protocol = 'https:', storage }) {
  const listeners = [];
  const timers = [];
  const frames = [];
  const frameWindow = {
    posted: [],
    postMessage(msg, target) {
      this.posted.push({ msg, target });
    },
  };
  const window = {
    addEventListener: (t, f) => t === 'message' && listeners.push(f),
    removeEventListener: (t, f) => {
      const i = listeners.indexOf(f);
      if (i >= 0) listeners.splice(i, 1);
    },
  };
  const document = {
    createElement() {
      const el = {
        attrs: {},
        style: {},
        loadListeners: [],
        errorListeners: [],
        parentNode: null,
        contentWindow: frameWindow,
        setAttribute(k, v) {
          this.attrs[k] = v;
        },
        addEventListener(t, f) {
          if (t === 'load') this.loadListeners.push(f);
          if (t === 'error') this.errorListeners.push(f);
        },
      };
      frames.push(el);
      return el;
    },
    body: {
      appendChild(el) {
        el.parentNode = this;
      },
      removeChild(el) {
        el.parentNode = null;
      },
    },
  };
  // Timers are kept with their delay so a test can tell the load limit from
  // the reply grace; a cleared timer becomes null.
  const setTimeout = (f, ms) => {
    timers.push({ f, ms });
    return timers.length;
  };
  const clearTimeout = (id) => {
    timers[id - 1] = null;
  };
  const fn = new Function(
    'window',
    'document',
    'location',
    'localStorage',
    'setTimeout',
    'clearTimeout',
    `${receiverSrc}\nreturn freenetIdentityHandoff;`,
  )(window, document, { origin, protocol }, storage, setTimeout, clearTimeout);
  let doneCount = 0;
  fn(SOURCE, () => doneCount++);
  return {
    get doneCount() {
      return doneCount;
    },
    frames,
    frameWindow,
    listeners,
    load() {
      frames[0].loadListeners.forEach((f) => f());
    },
    error() {
      frames[0].errorListeners.forEach((f) => f());
    },
    // Delays of the timers still pending.
    pending() {
      return timers.filter((t) => t).map((t) => t.ms);
    },
    deliver(ev) {
      listeners.slice().forEach((f) => f(ev));
    },
    // Fire the pending timers with this delay (all pending ones if omitted).
    fireTimer(ms) {
      timers.forEach((t, i) => {
        if (t && (ms === undefined || t.ms === ms)) {
          timers[i] = null;
          t.f();
        }
      });
    },
  };
}

console.log('receiver');
{
  const s = makeStorage({ __freenet_user_token__: 'existing' });
  const r = runReceiver({ storage: s });
  check('existing key: done synchronously', r.doneCount === 1);
  check('existing key: no iframe', r.frames.length === 0);
}
{
  const s = makeStorage({ __freenet_identity_handoff__: '1' });
  const r = runReceiver({ storage: s });
  check(
    'already ran once (e.g. after New ID): done synchronously, no iframe',
    r.doneCount === 1 && r.frames.length === 0,
  );
}
{
  const r = runReceiver({ storage: makeStorage(), protocol: 'http:' });
  check('http: no handoff', r.doneCount === 1 && r.frames.length === 0);
}
{
  const r = runReceiver({ storage: makeStorage(), origin: SOURCE });
  check(
    'on the source origin itself: no handoff',
    r.doneCount === 1 && r.frames.length === 0,
  );
}
{
  const s = makeStorage();
  const r = runReceiver({ storage: s });
  check('no key: waits', r.doneCount === 0);
  check(
    'no key: hidden iframe to the source page',
    r.frames.length === 1 &&
      r.frames[0].src === `${SOURCE}/v1/hosted/handoff` &&
      r.frames[0].style.display === 'none' &&
      r.frames[0].parentNode !== null,
  );
  r.load();
  check(
    'asks the frame, targeted at the source origin only',
    r.frameWindow.posted.length === 1 &&
      r.frameWindow.posted[0].target === SOURCE &&
      r.frameWindow.posted[0].msg.type === 'freenet-identity-handoff-request',
  );
  r.deliver({
    source: r.frameWindow,
    origin: 'https://evil.example.test',
    data: reply,
  });
  r.deliver({ source: {}, origin: SOURCE, data: reply });
  r.deliver({ source: r.frameWindow, origin: SOURCE, data: { type: 'other' } });
  check(
    'wrong origin, wrong window, other messages: ignored and still waiting',
    r.doneCount === 0 && !s.map.has('__freenet_user_token__'),
  );
  r.deliver({ source: r.frameWindow, origin: SOURCE, data: reply });
  check(
    'valid reply: key stored',
    s.getItem('__freenet_user_token__') === TOKEN,
  );
  check('valid reply: done once', r.doneCount === 1);
  check(
    'valid reply: marked as ran',
    s.getItem('__freenet_identity_handoff__') === '1',
  );
  check('valid reply: iframe removed', r.frames[0].parentNode === null);
  check('valid reply: listener removed', r.listeners.length === 0);
  check('valid reply: no timer pending', r.pending().length === 0);
  r.fireTimer();
  check('timer after reply: still done once', r.doneCount === 1);
}
{
  const s = makeStorage();
  const r = runReceiver({ storage: s });
  r.load();
  // Another tab of this origin minted a key while this one waited.
  s.setItem('__freenet_user_token__', 'minted-by-other-tab');
  r.deliver({ source: r.frameWindow, origin: SOURCE, data: reply });
  check(
    'a key stored meanwhile is not overwritten',
    s.getItem('__freenet_user_token__') === 'minted-by-other-tab' &&
      r.doneCount === 1,
  );
}
{
  const s = makeStorage();
  const r = runReceiver({ storage: s });
  r.load();
  r.deliver({
    source: r.frameWindow,
    origin: SOURCE,
    data: { type: 'freenet-identity-handoff', token: null },
  });
  check(
    'source has no key: done, nothing stored (the caller mints)',
    r.doneCount === 1 && !s.map.has('__freenet_user_token__'),
  );
}
{
  const s = makeStorage();
  const r = runReceiver({ storage: s });
  r.load();
  r.deliver({
    source: r.frameWindow,
    origin: SOURCE,
    data: { type: 'freenet-identity-handoff', token: 'has space' },
  });
  check(
    'implausible key: not stored',
    r.doneCount === 1 && !s.map.has('__freenet_user_token__'),
  );
}
{
  const s = makeStorage();
  const r = runReceiver({ storage: s });
  check(
    'before load: only the load limit is pending',
    r.pending().join() === '5000',
  );
  r.fireTimer(5000);
  check('frame never loads: done once at the load limit', r.doneCount === 1);
  check(
    'load limit: marked as ran',
    s.getItem('__freenet_identity_handoff__') === '1',
  );
  check('load limit: iframe removed', r.frames[0].parentNode === null);
  r.load();
  r.deliver({ source: r.frameWindow, origin: SOURCE, data: reply });
  check(
    'late load and reply after the load limit: ignored',
    r.doneCount === 1 &&
      !s.map.has('__freenet_user_token__') &&
      r.frameWindow.posted.length === 0,
  );
}
{
  const s = makeStorage();
  const r = runReceiver({ storage: s });
  r.load();
  check(
    'after load: the load limit is replaced by the reply grace',
    r.pending().join() === '1000',
  );
  check('after load: still waiting', r.doneCount === 0);
  r.fireTimer(1000);
  check(
    'loaded but no reply (404 or silent page): done at the reply grace',
    r.doneCount === 1 &&
      s.getItem('__freenet_identity_handoff__') === '1' &&
      !s.map.has('__freenet_user_token__') &&
      r.frames[0].parentNode === null,
  );
}
{
  const s = makeStorage();
  const r = runReceiver({ storage: s });
  r.error();
  check(
    'frame load error: done at once, marked, nothing pending',
    r.doneCount === 1 &&
      s.getItem('__freenet_identity_handoff__') === '1' &&
      r.pending().length === 0 &&
      r.frames[0].parentNode === null,
  );
  r.load();
  check(
    'load after an error: no request sent',
    r.frameWindow.posted.length === 0 && r.doneCount === 1,
  );
}
{
  const throwing = {
    getItem() {
      throw new Error('denied');
    },
    setItem() {
      throw new Error('denied');
    },
  };
  const r = runReceiver({ storage: throwing });
  check(
    'storage throws: done synchronously',
    r.doneCount === 1 && r.frames.length === 0,
  );
}

// --- 3. Whole source script against fakes ---------------------------------

function runSource({
  origin = SOURCE,
  framed = true,
  storage,
  allowed = [WEB],
}) {
  const listeners = [];
  const parent = {
    posted: [],
    postMessage(msg, target) {
      this.posted.push({ msg, target });
    },
  };
  const window = {
    addEventListener: (t, f) => t === 'message' && listeners.push(f),
  };
  window.parent = framed ? parent : window;
  new Function(
    'window',
    'location',
    'localStorage',
    `${sourceSrc}\nreturn freenetIdentityHandoffSource;`,
  )(
    window,
    { origin },
    storage,
  )(SOURCE, allowed);
  return {
    parent,
    listeners,
    deliver(ev) {
      listeners.forEach((f) => f(ev));
    },
  };
}

console.log('source');
{
  const s = runSource({
    storage: makeStorage({ __freenet_user_token__: TOKEN }),
  });
  s.deliver({ source: s.parent, origin: WEB, data: req });
  check(
    'allowlisted parent: key posted to exactly its origin',
    s.parent.posted.length === 1 &&
      s.parent.posted[0].target === WEB &&
      s.parent.posted[0].msg.token === TOKEN,
  );
  s.deliver({
    source: s.parent,
    origin: 'https://evil.example.test',
    data: req,
  });
  s.deliver({ source: {}, origin: WEB, data: req });
  check(
    'other origin or other window: nothing posted',
    s.parent.posted.length === 1,
  );
}
{
  const s = runSource({ storage: makeStorage() });
  s.deliver({ source: s.parent, origin: WEB, data: req });
  check(
    'no key: answers null and does not mint',
    s.parent.posted.length === 1 && s.parent.posted[0].msg.token === null,
  );
}
{
  const s = runSource({ storage: makeStorage(), framed: false });
  check('not framed: no listener', s.listeners.length === 0);
}
{
  const s = runSource({
    storage: makeStorage(),
    origin: 'https://evil.example.test',
  });
  check('not on the source origin: no listener', s.listeners.length === 0);
}

// --- 4. "New ID" must stop a later handoff from restoring the old key -----
// The whole hosted bar script runs against a fake DOM, and the real New ID
// click handler is invoked, so dropping or moving the marker write fails here.

function runHostedBar({ storage, confirmAnswer }) {
  const elements = new Map();
  const element = () => ({
    listeners: {},
    style: {},
    textContent: '',
    classList: { toggle() {}, remove() {}, add() {} },
    contains: () => false,
    setAttribute() {},
    addEventListener(t, f) {
      (this.listeners[t] = this.listeners[t] || []).push(f);
    },
  });
  const document = {
    getElementById(id) {
      if (!elements.has(id)) elements.set(id, element());
      return elements.get(id);
    },
    addEventListener() {},
  };
  const location = {
    origin: WEB,
    reloads: 0,
    reload() {
      this.reloads++;
    },
  };
  const window = {
    addEventListener() {},
    confirm: () => confirmAnswer,
    location,
  };
  new Function(
    'window',
    'document',
    'location',
    'localStorage',
    'setTimeout',
    hostedBarSrc,
  )(window, document, location, storage, () => 0);
  const newId = elements.get('fnnewid');
  (newId ? newId.listeners.click || [] : []).forEach((f) => f({}));
  return {
    location,
    handlers: newId ? (newId.listeners.click || []).length : 0,
  };
}

{
  const s = makeStorage({ __freenet_user_token__: TOKEN });
  const b = runHostedBar({ storage: s, confirmAnswer: true });
  check('hosted bar: New ID has a click handler', b.handlers === 1);
  check(
    'New ID: old key removed, handoff marked as ran, page reloaded',
    !s.map.has('__freenet_user_token__') &&
      s.getItem('__freenet_identity_handoff__') === '1' &&
      b.location.reloads === 1,
  );
  // The reload then runs the receiver on this storage: it must not ask the
  // source for the old key.
  const r = runReceiver({ storage: s });
  check(
    'reload after New ID: no handoff, the shell mints a fresh key',
    r.doneCount === 1 && r.frames.length === 0,
  );
}
{
  const s = makeStorage({ __freenet_user_token__: TOKEN });
  const b = runHostedBar({ storage: s, confirmAnswer: false });
  check(
    'New ID cancelled: storage untouched, no reload',
    s.getItem('__freenet_user_token__') === TOKEN &&
      !s.map.has('__freenet_identity_handoff__') &&
      b.location.reloads === 0,
  );
}

if (failures) {
  console.error(`\n${failures} check(s) failed`);
  process.exit(1);
}
console.log('\nall identity handoff checks passed');
