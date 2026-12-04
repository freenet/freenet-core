// Executable unit test for the hosted busy page's inline script (#5773),
// `BUSY_PAGE_SCRIPT` in `client_api/hosted_admission.rs`. The Rust tests only
// check that the script text is on the page and that the CSP hash matches it;
// this runs it. It reads the Rust string literal verbatim, decodes it the way
// rustc does, checks it against the pinned CSP hash, and executes it against a
// stub DOM:
//
//   - the URL fragment is copied onto the local link, which the server could
//     not do because a fragment never reaches it;
//   - the retry link points at this URL without the shell's `_freload` stamp,
//     keeping every other parameter and the fragment, on this origin even
//     when the path starts with `//`;
//   - a page missing either link does not throw.
//
// What this cannot see: a real engine applying the CSP. The hash check below is
// the same computation a browser performs on the script's bytes.
//
// Run via `npm test` in crates/core/src/server. Exits non-zero on any mismatch.

import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const src = readFileSync(join(here, 'client_api/hosted_admission.rs'), 'utf8');

function rustLiteral(name) {
  const m = src.match(new RegExp(`const ${name}: &str = "((?:[^"\\\\]|\\\\.)*)";`, 's'));
  if (!m) throw new Error(`${name} not found in hosted_admission.rs`);
  // rustc: a backslash before a newline drops the newline and the next line's
  // leading whitespace; \" and \\ are the only other escapes the literal uses.
  return m[1]
    .replace(/\\\n\s*/g, '')
    .replace(/\\(["\\])/g, '$1');
}

const script = rustLiteral('BUSY_PAGE_SCRIPT');
const pinned = rustLiteral('BUSY_PAGE_SCRIPT_CSP_HASH');

let failures = 0;
function check(cond, msg) {
  if (!cond) {
    failures++;
    console.error(`FAIL: ${msg}`);
  }
}
function eq(actual, expected, msg) {
  check(actual === expected, `${msg}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
}

eq(
  `sha256-${createHash('sha256').update(script, 'utf8').digest('base64')}`,
  pinned,
  'the CSP hash pins the script',
);

const LOCAL = 'http://127.0.0.1:7509/v1/contract/web/KEY/rooms?invitation=x';

function run({ pathname, search, hash, links = ['local', 'retry'] }) {
  const elements = {};
  if (links.includes('local')) elements.local = { href: LOCAL };
  if (links.includes('retry')) elements.retry = { href: '' };
  const document = { getElementById: (id) => elements[id] || null };
  const location = { origin: 'https://web.example', pathname, search, hash };
  new Function('document', 'location', script)(document, location);
  return elements;
}

{
  const e = run({
    pathname: '/v1/contract/web/KEY/rooms',
    search: '?invitation=x&_freload=1700000000000-2',
    hash: '#room/5',
  });
  eq(e.local.href, `${LOCAL}#room/5`, 'local link gains the fragment');
  eq(
    e.retry.href,
    'https://web.example/v1/contract/web/KEY/rooms?invitation=x#room/5',
    'retry drops _freload, keeps the rest',
  );
}
{
  const e = run({ pathname: '/about', search: '?_freload=1-1', hash: '' });
  eq(e.local.href, LOCAL, 'no fragment leaves the local link alone');
  eq(e.retry.href, 'https://web.example/about', 'a query of only the stamp leaves no "?"');
}
{
  const e = run({ pathname: '/', search: '?a=1&_freload=1-1&b=2', hash: '#x' });
  eq(e.retry.href, 'https://web.example/?a=1&b=2#x', 'the stamp is dropped from the middle of the query');
}
{
  const e = run({ pathname: '/', search: '', hash: '#x' });
  eq(e.retry.href, 'https://web.example/#x', 'no query');
}
{
  // On a custom domain the path can start with `//`; on its own that would be
  // a protocol-relative URL naming another host.
  const e = run({ pathname: '//evil.example/', search: '', hash: '' });
  eq(e.retry.href, 'https://web.example//evil.example/', 'the retry link stays on this origin');
}
try {
  run({ pathname: '/', search: '', hash: '#x', links: [] });
} catch (err) {
  check(false, `a page without the links must not throw: ${err}`);
}

if (failures) {
  console.error(`${failures} failure(s)`);
  process.exit(1);
}
console.log('hosted_busy_page: all checks passed');
