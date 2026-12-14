// Executable unit test for the custom-domain clean-URL helpers in
// `path_handlers/assets/shell_bridge.js` (consent key, address-bar path for a
// same-contract hop, target of a cross-contract hop).
//
// On a custom domain the shell is told `cleanUrls: true` and the public
// origin. Three things must then hold:
//   - the address bar shows `/about`, not `/v1/contract/web/<id>/about`;
//   - the notification consent key still comes from the contract prefix (taken
//     from the iframe's data-src, since the address bar no longer carries it);
//   - a link to another contract leaves for the public origin, because the
//     custom domain 404s every contract but its own.
// Outside clean-URL mode every helper must return exactly what the shell
// produced before.
//
// Same extract-verbatim-between-markers technique as
// shell_bridge_perm_label.test.mjs. Run via `npm test` in
// crates/core/src/server. Exits non-zero on any mismatch.

import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const assetPath = join(here, 'path_handlers/assets/shell_bridge.js');
const src = readFileSync(assetPath, 'utf8');

const b = src.indexOf('clean-urls:BEGIN');
const e = src.indexOf('clean-urls:END');
if (b < 0 || e < 0 || e < b) {
  console.error(`FAIL: clean-urls markers not found in ${assetPath}`);
  process.exit(1);
}
const region = src.slice(src.indexOf('function consentKeyFor(', b), e);
const { consentKeyFor, addressBarPath, crossContractTarget, inAppPath } =
  new Function(
    `${region}\nreturn { consentKeyFor, addressBarPath, crossContractTarget, inAppPath };`,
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

// The shell must actually route through the helpers, or this test guards
// nothing. Whitespace-stripped so a prettier reflow cannot disarm it.
const flat = src.replace(/\s+/g, '');
check(
  'same-contract pushState writes addressBarPath(...)',
  flat.includes(
    "history.pushState({__freenet_nav__:true,iframePath:newIframePath},'',addressBarPath(cleanPath,contractPrefix,CLEAN_URLS)+addressBarSearch(resolved.href)+cappedHash,);",
  ),
);
check(
  'cross-contract hop assigns crossContractTarget(...)',
  flat.includes(
    'window.location.assign(crossContractTarget(cleanPath,resolved.search,cappedHash,CLEAN_URLS,PUBLIC_ORIGIN,),);',
  ),
);
check(
  'consent key reads data-src only in clean-URL mode',
  flat.includes(
    "varpath=CLEAN_URLS?(iframe&&iframe.getAttribute('data-src'))||'':location.pathname;returnconsentKeyFor(path);",
  ),
);
check(
  'the navigate handler maps the target through inAppPath(...)',
  flat.includes(
    'varcleanPath=inAppPath(resolved.pathname,contractPrefix,CLEAN_URLS,);if(cleanPath!==resolved.pathname)resolved.pathname=cleanPath;',
  ) && flat.includes('varnewPrefixMatch=cleanPath.match(CONTRACT_PREFIX_RE);'),
);
check(
  'CLEAN_URLS needs an explicit true',
  flat.includes('varCLEAN_URLS=!!(options&&options.cleanUrls===true);'),
);

const ID = 'EqJ5YpEEV3XLqEvKWLQHFhGAac2qXzSUoE6k2zbdnXBr';
const PREFIX = `/v1/contract/web/${ID}/`;

// --- addressBarPath ------------------------------------------------------
check(
  'clean mode strips the prefix of a sub-page',
  addressBarPath(`${PREFIX}about`, PREFIX, true) === '/about',
);
check(
  'clean mode maps the contract root to /',
  addressBarPath(PREFIX, PREFIX, true) === '/',
);
check(
  'clean mode keeps a deep path and its encoding',
  addressBarPath(`${PREFIX}docs/a%20b/c.html`, PREFIX, true) ===
    '/docs/a%20b/c.html',
);
check(
  'clean mode leaves a path outside the prefix alone',
  addressBarPath('/v1/contract/web/OTHER/x', PREFIX, true) ===
    '/v1/contract/web/OTHER/x',
);
check(
  'off: the prefixed path is unchanged',
  addressBarPath(`${PREFIX}about`, PREFIX, false) === `${PREFIX}about`,
);
check(
  'off with no prefix known: unchanged',
  addressBarPath(`${PREFIX}about`, null, true) === `${PREFIX}about`,
);
// A path that would start `//` or `/\` after the prefix is stripped would
// be read by the browser as a protocol-relative URL (another host).
for (const tail of [
  '/evil.example/x',
  '//evil.example/x',
  '\\evil.example/x',
  '/\\evil.example/x',
]) {
  const out = addressBarPath(`${PREFIX}${tail}`, PREFIX, true);
  check(
    `leading slashes collapse: ${JSON.stringify(tail)}`,
    out === '/evil.example/x',
  );
}

// --- crossContractTarget -------------------------------------------------
const OTHER = '/v1/contract/web/OTHERKEY/page';
check(
  'clean mode sends another contract to the public origin',
  crossContractTarget(
    OTHER,
    '?invite=x',
    '#room',
    true,
    'https://try.freenet.org',
  ) === 'https://try.freenet.org/v1/contract/web/OTHERKEY/page?invite=x#room',
);
check(
  'off: relative, as before',
  crossContractTarget(
    OTHER,
    '?invite=x',
    '#room',
    false,
    'https://try.freenet.org',
  ) === `${OTHER}?invite=x#room`,
);
check(
  'clean mode without a public origin stays relative',
  crossContractTarget(OTHER, '', '', true, null) === OTHER,
);

// --- inAppPath -----------------------------------------------------------
check(
  'clean mode: a root-relative page gets the prefix',
  inAppPath('/about', PREFIX, true) === `${PREFIX}about`,
);
check(
  'clean mode: the root maps to the contract root',
  inAppPath('/', PREFIX, true) === PREFIX,
);
check(
  'clean mode: a deep path keeps its encoding',
  inAppPath('/docs/a%20b/c.html', PREFIX, true) ===
    `${PREFIX}docs/a%20b/c.html`,
);
check(
  'clean mode: leading slashes collapse (no protocol-relative result)',
  inAppPath('//evil.example/x', PREFIX, true) === `${PREFIX}evil.example/x` &&
    inAppPath('/\\evil.example/x', PREFIX, true) === `${PREFIX}evil.example/x`,
);
for (const p of [
  `${PREFIX}about`,
  '/v1/contract/web/OTHERKEY/page',
  '/v2/contract/web/OTHERKEY/',
  '/v1/contract/web',
]) {
  check(
    `clean mode: contract-web path unchanged: ${p}`,
    inAppPath(p, PREFIX, true) === p,
  );
}
// The reserved paths are read from the Rust source, so the two lists
// cannot drift apart.
const rust = readFileSync(join(here, 'custom_domains.rs'), 'utf8');
const fnStart = rust.indexOf('fn is_reserved_path(');
const fnBody = rust.slice(fnStart, rust.indexOf('\n}\n', fnStart));
const exact = [...fnBody.matchAll(/"(\/[^"]*)"/g)].map((m) => m[1]);
check(
  'reserved list read from is_reserved_path',
  fnStart >= 0 && exact.length >= 10 && exact.includes('/permission/'),
);
for (const p of exact) {
  const probe = p.endsWith('/') ? `${p}x` : p;
  check(
    `clean mode: reserved path unchanged: ${probe}`,
    inAppPath(probe, PREFIX, true) === probe,
  );
}
for (const p of [
  '/v1/versions',
  '/v1/hosted/import',
  '/permission',
  '/v3/version',
]) {
  check(
    `clean mode: non-reserved look-alike is a page: ${p}`,
    inAppPath(p, PREFIX, true) === PREFIX + p.slice(1),
  );
}
check('off: unchanged', inAppPath('/about', PREFIX, false) === '/about');
check(
  'no prefix known: unchanged',
  inAppPath('/about', null, true) === '/about',
);

// --- consentKeyFor -------------------------------------------------------
check(
  'data-src (with __sandbox query) yields the contract key',
  consentKeyFor(`${PREFIX}about?__sandbox=1`) === `freenet_notify:${ID}`,
);
check(
  'same key as the prefixed pathname gives',
  consentKeyFor(`${PREFIX}about`) ===
    consentKeyFor(`${PREFIX}about?__sandbox=1`),
);
check(
  'a clean pathname has no key (so it must not be used in clean mode)',
  consentKeyFor('/about') === null,
);
check(
  'percent-encoded spelling canonicalises',
  consentKeyFor('/v1/contract/web/%41BC/') === 'freenet_notify:ABC',
);
check(
  consentKeyFor(`${PREFIX}about?__sandbox=1`, 'freenet_geo:') ===
    `freenet_geo:${ID}`,
  'consentKeyFor: the geolocation key uses its own prefix, same contract',
);

if (failures > 0) {
  console.error(`\n${failures} check(s) failed`);
  process.exit(1);
}
console.log('\nall clean-URL checks passed');
