// Executable unit test for the shell's peer-restart recovery safeguards in
// `path_handlers/assets/shell_bridge.js` (PR #4781, server-4401 design):
//
//   - `isTrustedStaleTokenClose` / `clampProxiedCloseCode` — the recovery is
//     driven by the node's TRUSTED 4401 close code, and a sandboxed contract
//     cannot forge it by asking the shell to close its own socket.
//   - `reloadUrlCapDecision` — a fail-CLOSED, storage-independent cap on
//     recovery reloads: the count lives in the `_freload` URL param (not
//     writable by the contract, always present even with no sessionStorage), so
//     a reload loop is bounded even in private/no-storage mode.
//
// Same extract-verbatim-between-markers technique as
// shell_bridge_notifications.test.mjs. Run via `npm test` in
// crates/core/src/server (wired into the lint-assets CI job). Exits non-zero on
// any mismatch.

import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const assetPath = join(here, 'path_handlers/assets/shell_bridge.js');
const src = readFileSync(assetPath, 'utf8');

// Return the source from the first occurrence of `needle` (a `function` decl)
// up to the END marker — dropping the marker-comment prose that precedes it, so
// `new Function` parses only real code.
function extractFrom(begin, end, needle) {
  const b = src.indexOf(begin);
  const e = src.indexOf(end);
  if (b < 0 || e < 0 || e < b) {
    console.error(
      `FAIL: could not find ${begin}/${end} markers in ${assetPath}. The ` +
        'code must stay bracketed by those markers so this test can extract it.',
    );
    process.exit(1);
  }
  const region = src.slice(b, e);
  const fnStart = region.indexOf(needle);
  if (fnStart < 0) {
    console.error(`FAIL: no \`${needle}\` between the ${begin} markers.`);
    process.exit(1);
  }
  return region.slice(fnStart);
}

// --- Extract the pure functions verbatim ---------------------------------
const reloadUrlCapDecision = new Function(
  `${extractFrom('reload-url-cap:BEGIN', 'reload-url-cap:END', 'function reloadUrlCapDecision(')}\nreturn reloadUrlCapDecision;`,
)();

const { isTrustedStaleTokenClose, clampProxiedCloseCode } = new Function(
  `${extractFrom('close-recovery-decision:BEGIN', 'close-recovery-decision:END', 'function isTrustedStaleTokenClose(')}\nreturn { isTrustedStaleTokenClose, clampProxiedCloseCode };`,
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

// 1. (a) A SERVER-initiated 4401 close triggers recovery; (b) an
//    IFRAME-requested (clientClosed) 4401 close is IGNORED.
{
  check(
    'server-initiated 4401 close triggers recovery',
    isTrustedStaleTokenClose(4401, false) === true,
  );
  check(
    'iframe-initiated 4401 close is IGNORED (cannot forge the trigger)',
    isTrustedStaleTokenClose(4401, true) === false,
  );
  check(
    'a normal (1000) close does not trigger recovery',
    isTrustedStaleTokenClose(1000, false) === false,
  );
  check(
    'an abnormal (1006) close does not trigger recovery',
    isTrustedStaleTokenClose(1006, false) === false,
  );
}

// 2. The close proxy clamps app-range codes so an iframe can't even surface
//    4401 to onclose (second, independent guard).
{
  check('clamps 4401 -> 1000', clampProxiedCloseCode(4401) === 1000);
  check('clamps 4000 -> 1000', clampProxiedCloseCode(4000) === 1000);
  check('clamps 4999 -> 1000', clampProxiedCloseCode(4999) === 1000);
  check('leaves 1000 alone', clampProxiedCloseCode(1000) === 1000);
  check('leaves 3000 (non app-range) alone', clampProxiedCloseCode(3000) === 3000);
  check('leaves undefined alone', clampProxiedCloseCode(undefined) === undefined);
}

// 3. reloadUrlCapDecision: fail-CLOSED URL cap. No sessionStorage is touched —
//    the cap lives entirely in the `_freload` URL param — so it holds in
//    private/no-storage mode (the fail-open bug the old design had). Simulate a
//    reload loop by feeding each decision's URL back in at a fixed `now`.
{
  const NOW = 1_000_000;
  let href = 'https://node.example/v1/contract/web/KEY/';
  let allowed = 0;
  let refusedAt = -1;
  for (let i = 0; i < 6; i++) {
    const d = reloadUrlCapDecision(href, NOW);
    if (d.allow) {
      allowed++;
      href = d.url; // carry the incremented count forward, as location.replace would
    } else {
      refusedAt = i;
      break;
    }
  }
  check('cap allows exactly MAX=3 reloads in the window', allowed === 3);
  check('cap fails CLOSED on the 4th reload (loop bounded, no storage)', refusedAt === 3);
  check('the count is carried in the _freload URL param', /_freload=\d+-3/.test(href));
}

// 4. Rolling window: once the window elapses, a fresh budget is granted (so a
//    genuine later restart can still recover) — but only then.
{
  const start = 2_000_000;
  // A URL whose window is already maxed (count 3) started at `start`.
  const maxed = 'https://node.example/app/?_freload=' + start + '-3';
  const withinWindow = reloadUrlCapDecision(maxed, start + 59999);
  check('a maxed window within 60s is refused', withinWindow.allow === false);
  const afterWindow = reloadUrlCapDecision(maxed, start + 60000);
  check(
    'a reload whose window elapsed (>=60s) gets a fresh budget',
    afterWindow.allow === true,
  );
  check(
    'the fresh window restarts the count at 1',
    /_freload=\d+-1/.test(afterWindow.url),
  );
}

// 5. A malformed `_freload` (only reachable by a user hand-editing the URL,
//    never by the sandboxed contract) resets to a fresh window rather than
//    wedging — the loop bound still holds because each reload re-increments.
{
  const d = reloadUrlCapDecision(
    'https://node.example/app/?_freload=garbage',
    3_000_000,
  );
  check('malformed _freload resets to a fresh, allowed window', d.allow === true);
  check(
    'malformed _freload is replaced with a well-formed count',
    /_freload=\d+-1/.test(d.url),
  );
}

// 6. A FUTURE-dated window start (backward wall-clock correction) is not
//    trusted — it resets to a fresh window rather than wedging the cap.
{
  const d = reloadUrlCapDecision(
    'https://node.example/app/?_freload=99999999999999-3',
    3_500_000,
  );
  check('future-dated window start resets to a fresh, allowed window', d.allow === true);
}

// 7. freloadStripDecision: once the shell is served (the app link answered),
//    `_freload` is dropped from the address bar so a link copied from it later
//    is a FRESH link (a stale stamp sends a top-level open on a joining node
//    straight to the dashboard, or on a custom domain to a "reload this tab"
//    message: connecting.html's expired-window branch). It
//    may only be dropped when doing so cannot change the cap above: a count of
//    0 (the connecting page's own stamp) at once, a live window only once it
//    has expired. Property: from the moment the decision says strip, for every
//    later time, the cap answers the stripped URL no more permissively than
//    the stamped one — never a fresh budget the stamped URL would refuse.
const freloadStripDecision = new Function(
  `${extractFrom('reload-url-cap:BEGIN', 'reload-url-cap:END', 'function reloadUrlCapDecision(')}\nreturn freloadStripDecision;`,
)();
{
  const base = 'http://n.test/v1/contract/web/k/';
  const T = 10_000_000;
  const countOf = (u) => Number(/_freload=\d+-(\d+)/.exec(u)[1]);
  let swept = 0;
  let deferred = 0;
  let violations = 0;
  let firstViolation = null;
  let maxDelay = 0;
  // One stamp: stripped (now or after its delay), every later reload decision
  // compared. A delay is re-decided when it fires (stripFreload), so a clamped
  // delay is followed until the decision says "now" (bounded: a stamp years
  // ahead re-decides every WINDOW_MS, so the walk is capped and counted).
  const sweep = (raw, label) => {
    const href = `${base}?view=chat&_freload=${raw}#m`;
    let at = T;
    let d = freloadStripDecision(href, at);
    if (!d) {
      violations++;
      return;
    }
    if (d.url !== `${base}?view=chat#m`) violations++;
    if (d.delay > 0) deferred++;
    for (let hops = 0; d.delay > 0 && hops < 3; hops++) {
      maxDelay = Math.max(maxDelay, d.delay);
      at += d.delay;
      d = freloadStripDecision(href, at);
    }
    maxDelay = Math.max(maxDelay, d.delay);
    // Every reload decision from the moment of stripping on: the stripped
    // URL is never allowed where the stamped one is refused, and never
    // carries a lower count.
    for (const later of [0, 1, 1_000, 30_000, 59_999, 60_000, 120_000]) {
      const t = at + d.delay + later;
      const a = reloadUrlCapDecision(href, t);
      const b = reloadUrlCapDecision(d.url, t);
      swept++;
      if (b.allow && !a.allow) {
        violations++;
        firstViolation ??= `${label}, stripped after ${at - T + d.delay} ms, reload at +${later} ms`;
      }
      const ca = /_freload=\d+-(\d+)/.test(a.url) ? countOf(a.url) : 0;
      const cb = /_freload=\d+-(\d+)/.test(b.url) ? countOf(b.url) : 0;
      if (a.allow && b.allow && cb < ca) violations++;
    }
  };
  for (const age of [
    0, 1, 5_000, 59_999, 60_000, 60_001, 3_600_000, -5_000, -120_000,
    // Far future (review of #5750): a hand-made link or a stamp written before
    // a large backwards clock correction — years ahead.
    -3 * 365 * 86_400_000,
  ]) {
    for (const count of [0, 1, 2, 3, 4]) sweep(`${T - age}-${count}`, `stamp age ${age} count ${count}`);
  }
  // Malformed stamps (review of #5750): each the cap already reads as fresh.
  for (const raw of ['abc', '5-abc', '', '-', `${T}-NaN`, `${T - 5_000}-`, 'NaN-2']) sweep(raw, `malformed ${JSON.stringify(raw)}`);
  check(
    `stripping never loosens the reload cap (${swept} cases${firstViolation ? `; first: ${firstViolation}` : ''})`,
    violations === 0 && swept > 200,
  );
  check(
    `a live window (count >= 1) is kept until it expires (${deferred} deferred)`,
    deferred > 0,
  );
  check(
    `no strip timer is longer than the window (longest ${maxDelay} ms)`,
    maxDelay <= 60_000,
  );
  check(
    'a stamp years in the future re-decides every window, never a delay past it',
    freloadStripDecision(`${base}?_freload=99999999999999-1`, T).delay === 60_000,
  );
  // ...and is still kept when the clock reaches it, through its whole window,
  // while the cap honours it (Codex on #5750: the sweep's three hops never got
  // there). Dropped only at its end, when the cap gives a fresh budget anyway.
  {
    const S = T + 3 * 365 * 86_400_000;
    const far = `${base}?_freload=${S}-3`;
    const keptThrough = freloadStripDecision(far, S - 1).delay > 0 && [S, S + 1, S + 30_000, S + 59_999].every(
      (t) => freloadStripDecision(far, t).delay > 0 && !reloadUrlCapDecision(far, t).allow,
    );
    check(
      'a far-future maxed stamp is kept through its own window (the cap refuses there)',
      keptThrough && freloadStripDecision(far, S + 60_000).delay === 0,
    );
  }
  // The two windows are one value: the strip is cap-safe only because it
  // expires a stamp exactly when the cap stops honouring it.
  {
    const windowOf = (fn) => {
      const at = src.indexOf(`function ${fn}(`);
      const m = /var WINDOW_MS = (\d+);/.exec(src.slice(at));
      return m && Number(m[1]);
    };
    const cap = windowOf('reloadUrlCapDecision');
    const strip = windowOf('freloadStripDecision');
    check(
      `freloadStripDecision's WINDOW_MS equals reloadUrlCapDecision's (${strip} vs ${cap})`,
      cap !== null && cap === strip,
    );
  }
  check(
    "the connecting page's own stamp (count 0) is dropped at once",
    freloadStripDecision(`${base}?_freload=${T - 5_000}-0`, T).delay === 0,
  );
  check(
    'a live cap window is dropped only when it expires',
    freloadStripDecision(`${base}?_freload=${T - 5_000}-2`, T).delay === 55_000,
  );
  check(
    'no _freload, nothing to do',
    freloadStripDecision(`${base}?view=chat`, T) === null,
  );
  check(
    'query and fragment survive',
    freloadStripDecision(`${base}?a=1&_freload=${T}-0&b=2#h`, T).url ===
      `${base}?a=1&b=2#h`,
  );
  // The app's own params keep their bytes (review of #5750): re-serialising
  // through URLSearchParams would turn `%20` into `+`, `~` into `%7E` and a
  // bare `flag` into `flag=` in the URL a person copies, and shell_page
  // forwards those bytes to the app unchanged.
  check(
    'the other params keep their exact bytes',
    freloadStripDecision(
      `${base}?sig=a~b&q=x%20y&flag&_freload=${T}-0&p=1%2B1#h`,
      T,
    ).url === `${base}?sig=a~b&q=x%20y&flag&p=1%2B1#h`,
  );
  check(
    'a pair starting with a literal ? is an app param, as the full query reads it',
    freloadStripDecision(`${base}??a=1&?_freload=x&_freload=${T}-0`, T).url ===
      `${base}??a=1&?_freload=x`,
  );
  check(
    'every _freload pair goes, an encoded name included',
    freloadStripDecision(`${base}?_fre%6Coad=1-0&a=1&_freload=2-0`, T).url ===
      `${base}?a=1`,
  );
  // THE CONTROL: stripping a live count-2 window at once WOULD loosen the
  // cap — it hands out a fresh budget of 3 where the stamped URL has 1 left.
  const live = `${base}?_freload=${T - 5_000}-3`;
  check(
    'control: an early strip of a maxed live window would be allowed where the cap refuses',
    reloadUrlCapDecision(live, T).allow === false &&
      reloadUrlCapDecision(base, T).allow === true,
  );
}

// 8. A same-contract navigation's frame path (iframe.src and the
//    history.state.iframePath Back/Forward restore) never carries the shell's
//    `_freload` stamp, whatever the encoding of its name, and keeps the app's
//    own query, the routing flag and the fragment (Codex on #5750).
{
  const sameContractFramePath = new Function(
    `${extractFrom('reload-url-cap:BEGIN', 'reload-url-cap:END', 'function reloadUrlCapDecision(')}\nreturn sameContractFramePath;`,
  )();
  const p = sameContractFramePath(
    'http://n.test/v1/contract/web/k/page?x=1&_freload=1000-0&_fre%6Coad=2-1&y=2',
    '#h',
  );
  check(
    `a same-contract frame path drops _freload (${p})`,
    !/_fre(load|%6Coad)/i.test(p),
  );
  check(
    'a same-contract frame path keeps the app query, __sandbox=1 and the hash',
    p === '/v1/contract/web/k/page?x=1&y=2&__sandbox=1#h',
  );
}

// 9. The address bar after a same-contract navigation keeps the link's own
//    query, but none of the params the node treats as its own: `__sandbox*`
//    and `authToken*` (prefix, percent-decoded names) and `_freload` (#6550).
{
  const addressBarSearch = new Function(
    `${extractFrom('reload-url-cap:BEGIN', 'reload-url-cap:END', 'function reloadUrlCapDecision(')}\nreturn addressBarSearch;`,
  )();
  const q = addressBarSearch(
    'http://n.test/v1/contract/web/k/page?room=abc&__sandbox=1&__sandbox_x=2&authToken=t&auth%54oken=u&_freload=1-0&_fre%6Coad=2-1&n=2#h',
  );
  check(`the address-bar query keeps only the app's params (${q})`, q === '?room=abc&n=2');
  check(
    'a link with no query gives an empty address-bar query',
    addressBarSearch('http://n.test/v1/contract/web/k/page#h') === '',
  );
  check(
    'a link whose only params are the node\'s gives an empty address-bar query',
    addressBarSearch('http://n.test/v1/contract/web/k/page?__sandbox=1') === '',
  );
  const raw = addressBarSearch(
    'http://n.test/p?q=a%20b&t=x~y&flag&__sandbox=1&z=1+2&_freload=1-0',
  );
  check(
    `the app's pairs keep their exact bytes when a reserved one is dropped (${raw})`,
    raw === '?q=a%20b&t=x~y&flag&z=1+2',
  );
  check(
    'empty pairs are dropped',
    addressBarSearch('http://n.test/p?&a=1&&b=2&') === '?a=1&b=2',
  );
  check(
    'an app param merely containing a reserved name is kept',
    addressBarSearch('http://n.test/p?x__sandbox=1&myauthToken=2') === '?x__sandbox=1&myauthToken=2',
  );
}

if (failures > 0) {
  console.error(`\nshell-bridge-reload: ${failures} check(s) FAILED`);
  process.exit(1);
}
console.log('shell-bridge-reload: all checks passed');
