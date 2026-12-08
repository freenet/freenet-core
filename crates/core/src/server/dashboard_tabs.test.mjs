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
assert.ok(begin !== -1 && end !== -1 && end > begin, 'dash-tab markers present');

const snippet = source.slice(begin, end);
const ctx = vm.createContext({});
vm.runInContext(snippet, ctx);

const { normalizeDashboardTab, resolveDashboardTab } = ctx;
assert.equal(typeof normalizeDashboardTab, 'function');
assert.equal(typeof resolveDashboardTab, 'function');

// Default with no hash and no stored choice is Apps.
assert.equal(resolveDashboardTab('', null), 'apps');
assert.equal(resolveDashboardTab('', undefined), 'apps');
assert.equal(resolveDashboardTab('#', ''), 'apps');

// Recognised hashes override stored state in both directions.
assert.equal(resolveDashboardTab('#diagnostics', 'apps'), 'diagnostics');
assert.equal(resolveDashboardTab('#DIAGNOSTICS', 'apps'), 'diagnostics');
assert.equal(resolveDashboardTab('#advanced', 'apps'), 'diagnostics');
assert.equal(resolveDashboardTab('#apps', 'diagnostics'), 'apps');

// Unknown hash falls back to stored choice, then default 'apps'.
assert.equal(resolveDashboardTab('#unknown', 'diagnostics'), 'diagnostics');
assert.equal(resolveDashboardTab('#unknown', 'apps'), 'apps');
assert.equal(resolveDashboardTab('#unknown', null), 'apps');

// Stored choice is honoured when hash is empty, ignoring bogus values.
assert.equal(resolveDashboardTab('', 'diagnostics'), 'diagnostics');
assert.equal(resolveDashboardTab('', 'advanced'), 'diagnostics');
assert.equal(resolveDashboardTab('', 'apps'), 'apps');
assert.equal(resolveDashboardTab('', 'garbage'), 'apps');

console.log('dashboard_tabs.test.mjs: all assertions passed');
