// Node unit tests for the top-level dashboard view resolver in
// `home_page/assets/dashboard.js`. Runs under `npm test` in
// `crates/core/src/server/`.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const dir = path.dirname(fileURLToPath(import.meta.url));
const jsPath = path.join(dir, 'home_page/assets/dashboard.js');
const source = fs.readFileSync(jsPath, 'utf8');

const begin = source.indexOf('/* dash-tab:BEGIN');
const end = source.indexOf('/* dash-tab:END */');
assert.ok(
  begin !== -1 && end !== -1 && end > begin,
  'dash-tab markers present',
);

const snippet = source.slice(begin, end);
const ctx = vm.createContext({});
vm.runInContext(snippet, ctx);

const { normalizeDashboardTab, resolveDashboardTab } = ctx;
assert.equal(typeof normalizeDashboardTab, 'function');
assert.equal(typeof resolveDashboardTab, 'function');

// normalizeDashboardTab strictly allowlists 'apps' and 'diagnostics'.
assert.equal(normalizeDashboardTab('apps'), 'apps');
assert.equal(normalizeDashboardTab('diagnostics'), 'diagnostics');
assert.equal(normalizeDashboardTab('advanced'), null);
assert.equal(normalizeDashboardTab(''), null);
assert.equal(normalizeDashboardTab(null), null);
assert.equal(normalizeDashboardTab(42), null);

// Default with no hash and no stored choice is Apps.
assert.equal(resolveDashboardTab('', null), 'apps');
assert.equal(resolveDashboardTab('', undefined), 'apps');
assert.equal(resolveDashboardTab(null, null), 'apps');
assert.equal(resolveDashboardTab(123, 456), 'apps');
assert.equal(resolveDashboardTab('#', ''), 'apps');

// Recognised hashes override stored state in both directions (case-insensitive).
assert.equal(resolveDashboardTab('#diagnostics', 'apps'), 'diagnostics');
assert.equal(resolveDashboardTab('#DIAGNOSTICS', 'apps'), 'diagnostics');
assert.equal(resolveDashboardTab('#apps', 'diagnostics'), 'apps');
assert.equal(resolveDashboardTab('#APPS', 'diagnostics'), 'apps');

// Unknown hash falls back to stored choice, then default 'apps'.
assert.equal(resolveDashboardTab('#unknown', 'diagnostics'), 'diagnostics');
assert.equal(resolveDashboardTab('#unknown', 'apps'), 'apps');
assert.equal(resolveDashboardTab('#unknown', null), 'apps');

// A card inside the Diagnostics tab opens that tab, whatever was stored.
assert.equal(resolveDashboardTab('#diag-peers', null), 'diagnostics');
assert.equal(resolveDashboardTab('#diag-peers', 'apps'), 'diagnostics');
assert.equal(resolveDashboardTab('#DIAG-COUNTERS', 'apps'), 'diagnostics');
assert.equal(resolveDashboardTab('#diagram', 'apps'), 'apps');

// Stored choice is honoured when hash is empty, ignoring bogus values.
assert.equal(resolveDashboardTab('', 'diagnostics'), 'diagnostics');
assert.equal(resolveDashboardTab('', 'DIAGNOSTICS'), 'diagnostics');
assert.equal(resolveDashboardTab('', 'apps'), 'apps');
assert.equal(resolveDashboardTab('', 'APPS'), 'apps');
assert.equal(resolveDashboardTab('', 'garbage'), 'apps');

console.log('dashboard_tabs.test.mjs: all assertions passed');
