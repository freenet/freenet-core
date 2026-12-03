// Executable unit test for the custom-domain verification page's logic in
// `custom_domains/assets/domains_page.js`: input cleanup, turning a /check
// diagnosis into pass/fail lines with the right DNS record, and the
// "Activate HTTPS" retry loop.
//
// Same extract-verbatim-between-markers technique as
// shell_bridge_clean_urls.test.mjs. Run via `npm test` in
// crates/core/src/server. Exits non-zero on any mismatch.

import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const assetPath = join(here, 'custom_domains/assets/domains_page.js');
const src = readFileSync(assetPath, 'utf8');

const b = src.indexOf('domains:BEGIN');
const e = src.indexOf('domains:END');
if (b < 0 || e < 0 || e < b) {
  console.error(`FAIL: domains markers not found in ${assetPath}`);
  process.exit(1);
}
const region = src.slice(src.indexOf('\n', b), e);
const { domainFromInput, describeChecks, activateWithRetry } = new Function(
  `${region}\nreturn { domainFromInput, describeChecks, activateWithRetry };`,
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

// The page must render through textContent only, never markup.
check(
  'no innerHTML / insertAdjacentHTML / document.write',
  !/innerHTML|outerHTML|insertAdjacentHTML|document\.write/.test(src),
);
check(
  'activation fetch is no-cors, no-store',
  /mode:\s*'no-cors'/.test(src) && /cache:\s*'no-store'/.test(src),
);

// --- domainFromInput -----------------------------------------------------
check('trims', domainFromInput('  www.example.com ') === 'www.example.com');
check(
  'drops scheme and path',
  domainFromInput('https://www.example.com/about?x=1#y') === 'www.example.com',
);
check(
  'drops query only',
  domainFromInput('a.example.com?x') === 'a.example.com',
);
check('empty stays empty', domainFromInput('') === '');

// --- describeChecks ------------------------------------------------------
const ID = '4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi';
function diag(over) {
  return Object.assign(
    {
      domain: 'www.example.com',
      hostname: 'www.example.com',
      hostname_valid: true,
      hostname_error: null,
      txt_name: '_freenet.www.example.com',
      txt_records: [],
      txt_status: 'ok',
      contract: ID,
      ambiguous_contracts: [],
      host_addresses: ['203.0.113.10'],
      target_hosts: ['try.freenet.org'],
      target_addresses: ['203.0.113.10'],
      points_status: 'ok',
      verified: true,
      transient: false,
    },
    over,
  );
}
const states = (v) => v.lines.map((l) => l.state).join(',');

let v = describeChecks(diag({}), null);
check('verified: two passes', states(v) === 'pass,pass' && v.verified);

v = describeChecks(
  diag({ txt_status: 'missing', contract: null, verified: false }),
  null,
);
check('missing TXT fails', states(v) === 'fail,pass' && !v.verified);
check(
  'missing TXT shows the exact record with a placeholder id',
  v.lines[0].records.length === 1 &&
    v.lines[0].records[0].type === 'TXT' &&
    v.lines[0].records[0].name === '_freenet.www.example.com' &&
    v.lines[0].records[0].value === 'contract=YOUR_CONTRACT_ID',
);

v = describeChecks(
  diag({
    txt_status: 'no_contract',
    contract: null,
    txt_records: ['v=spf1 -all'],
    verified: false,
  }),
  null,
);
check(
  'no contract= token: shows what was found and the record',
  v.lines[0].detail.indexOf('v=spf1 -all') >= 0 &&
    v.lines[0].records[0].value === 'contract=YOUR_CONTRACT_ID',
);

v = describeChecks(
  diag({
    txt_status: 'ambiguous',
    contract: null,
    ambiguous_contracts: ['AAA', 'BBB'],
    verified: false,
  }),
  null,
);
check(
  'ambiguous: names both ids, asks to keep one, no record to add',
  v.lines[0].state === 'fail' &&
    v.lines[0].detail.indexOf('AAA, BBB') >= 0 &&
    /exactly one/.test(v.lines[0].fix) &&
    v.lines[0].records.length === 0,
);

v = describeChecks(
  diag({
    points_status: 'elsewhere',
    host_addresses: ['198.51.100.7'],
    verified: false,
  }),
  null,
);
check('elsewhere fails', states(v) === 'pass,fail');
check(
  'elsewhere shows the CNAME to the first target',
  v.lines[1].records[0].type === 'CNAME' &&
    v.lines[1].records[0].name === 'www.example.com' &&
    v.lines[1].records[0].value === 'try.freenet.org',
);
check(
  'elsewhere names the current address and the apex alternative',
  v.lines[1].detail.indexOf('198.51.100.7') >= 0 &&
    v.lines[1].fix.indexOf('A/AAAA records for 203.0.113.10') >= 0,
);

// The check endpoint leaves out non-public addresses; the page says so
// without inventing one.
v = describeChecks(
  diag({
    points_status: 'elsewhere',
    host_addresses: [],
    host_addresses_withheld: 1,
    verified: false,
  }),
  null,
);
check(
  'elsewhere with only a withheld address says "a private address"',
  v.lines[1].detail.indexOf('resolves to a private address,') >= 0,
);
v = describeChecks(
  diag({
    points_status: 'elsewhere',
    host_addresses: ['198.51.100.7'],
    host_addresses_withheld: 2,
    verified: false,
  }),
  null,
);
check(
  'elsewhere lists public addresses and counts withheld ones',
  v.lines[1].detail.indexOf('198.51.100.7, 2 private addresses') >= 0,
);

v = describeChecks(
  diag({ points_status: 'no_addresses', host_addresses: [], verified: false }),
  null,
);
check('no addresses: CNAME record', v.lines[1].records[0].type === 'CNAME');

v = describeChecks(
  diag({
    txt_status: 'lookup_failed',
    contract: null,
    verified: false,
    transient: true,
  }),
  null,
);
check('transient: retry, not fail', states(v) === 'warn,pass' && v.retry);

v = describeChecks(
  diag({
    txt_status: 'not_checked',
    points_status: 'not_checked',
    contract: null,
    verified: false,
    transient: true,
  }),
  null,
);
check('busy: both skipped, retry', states(v) === 'skip,skip' && v.retry);

v = describeChecks(
  diag({
    points_status: 'target_unavailable',
    verified: false,
    transient: true,
  }),
  null,
);
check(
  "target unavailable says it is not the domain's fault",
  v.lines[1].state === 'warn' &&
    /not a problem with your domain/.test(v.lines[1].detail),
);

v = describeChecks(
  diag({
    hostname: null,
    hostname_valid: false,
    hostname_error: 'bad label',
    domain: 'bad host',
    verified: false,
  }),
  null,
);
check(
  'invalid name: one failing line, nothing else checked',
  states(v) === 'fail' && v.lines[0].detail === 'bad label',
);

v = describeChecks(
  diag({ target_hosts: [], points_status: 'elsewhere', verified: false }),
  'fallback.example.org',
);
check(
  'falls back to the page target when the JSON has none',
  v.lines[1].records[0].value === 'fallback.example.org',
);

// --- activateWithRetry ---------------------------------------------------
function fakeClock() {
  let t = 0;
  return {
    now: () => t,
    sleep: (ms) => {
      t += ms;
      return Promise.resolve();
    },
  };
}

{
  const clock = fakeClock();
  let calls = 0;
  const res = await activateWithRetry('https://www.example.com/', {
    now: clock.now,
    sleep: clock.sleep,
    fetch: () => {
      calls++;
      return calls < 4
        ? Promise.reject(new TypeError('tls'))
        : Promise.resolve({});
    },
  });
  check('succeeds after retries', res.ok === true && res.attempts === 4);
  check('backs off 1+2+4 s before the 4th attempt', clock.now() === 7000);
}

{
  const clock = fakeClock();
  const waits = [];
  const res = await activateWithRetry('https://www.example.com/', {
    budgetMs: 60000,
    now: clock.now,
    sleep: (ms) => {
      waits.push(ms);
      return clock.sleep(ms);
    },
    fetch: () => Promise.reject(new TypeError('tls')),
  });
  check('gives up within the budget', res.ok === false && clock.now() <= 60000);
  check('backoff caps at 8 s', Math.max(...waits) === 8000);
  check('keeps trying for most of the minute', clock.now() >= 45000);
}

{
  const clock = fakeClock();
  let url = null;
  const res = await activateWithRetry('https://www.example.com/', {
    now: clock.now,
    sleep: clock.sleep,
    fetch: (u) => {
      url = u;
      return Promise.resolve({ type: 'opaque' });
    },
  });
  check(
    'an opaque response on the first try is success',
    res.ok && res.attempts === 1 && url === 'https://www.example.com/',
  );
}

if (failures > 0) {
  console.error(`\n${failures} check(s) failed`);
  process.exit(1);
}
console.log('\nall domains page checks passed');
