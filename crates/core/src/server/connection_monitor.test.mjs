// Executable behavioural test for the dashboard's "has the node stopped
// answering?" rule in `home_page/assets/dashboard.js`.
//
// The factory between the `connection-monitor:BEGIN`/`:END` markers is extracted
// verbatim and driven with a fake clock. What the page then DOES about it (the
// banner, the tab title and icon) needs a browser and is covered by
// `tests/playwright/tests/dashboard-connection.spec.ts`.
//
// Run via `npm test` in crates/core/src/server (wired into the lint-assets CI
// job). No dependencies beyond Node's stdlib. Exits non-zero on any mismatch.

import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import assert from 'node:assert/strict';

const here = dirname(fileURLToPath(import.meta.url));
const src = readFileSync(join(here, 'home_page/assets/dashboard.js'), 'utf8');
const region = src.match(
  /\/\* connection-monitor:BEGIN \*\/([\s\S]*?)\/\* connection-monitor:END \*\//,
);
assert.ok(region, 'dashboard.js must keep the connection-monitor markers');
const createConnectionMonitor = new Function(
  `${region[1]}\nreturn createConnectionMonitor;`,
)();

function makeWorld() {
  const world = { now: 1000, events: [] };
  world.monitor = createConnectionMonitor({
    now: () => world.now,
    onLost: (since) => world.events.push(`lost since ${since}`),
    onRecovered: () => world.events.push('recovered'),
  });
  return world;
}

// Two failures in a row are not enough, and an answer starts the count again.
{
  const w = makeWorld();
  for (let i = 0; i < 5; i++) {
    w.monitor.failed();
    w.monitor.failed();
    w.monitor.answered();
  }
  assert.deepEqual(w.events, [], 'short interruptions are never reported');
}

// The third failure reports the loss, once, dated from the last answer.
{
  const w = makeWorld();
  w.now = 6000;
  w.monitor.answered();
  for (let i = 0; i < 10; i++) {
    w.now += 5000;
    w.monitor.failed();
    assert.equal(w.events.length, i < 2 ? 0 : 1, `after failure ${i + 1}`);
  }
  assert.deepEqual(w.events, ['lost since 6000']);

  // Recovery is reported once, and a second outage is reported afresh.
  w.now = 90000;
  w.monitor.answered();
  w.now = 95000;
  w.monitor.answered();
  assert.deepEqual(w.events.slice(1), ['recovered']);
  for (let i = 0; i < 3; i++) w.monitor.failed();
  assert.deepEqual(w.events.slice(2), ['lost since 95000']);
}

// An answer that never reached the screen does not make its numbers newer.
{
  const times = [];
  let now = 1000;
  const monitor = createConnectionMonitor({
    now: () => now,
    onLost: (answered, shown) => times.push([answered, shown]),
    onRecovered: () => {},
  });
  const lose = () => {
    for (let i = 0; i < 3; i++) monitor.failed();
  };
  now = 2000;
  monitor.answered();
  lose();
  now = 3000;
  monitor.answered();
  monitor.shown();
  now = 4000;
  monitor.answered();
  lose();
  now = 5000;
  monitor.answered();
  monitor.shown();
  lose();
  assert.deepEqual(times, [
    [2000, 1000],
    [4000, 3000],
    [5000, 5000],
  ]);
}

// With no refresh answered yet, the page load itself was the last answer.
{
  const w = makeWorld();
  w.now = 50000;
  for (let i = 0; i < 3; i++) w.monitor.failed();
  assert.deepEqual(w.events, ['lost since 1000']);
}

// A suspicion is "being confirmed" only between the first failure and the
// verdict: the scheduler polls faster during it, so it must not last.
{
  const w = makeWorld();
  const seen = [w.monitor.isConfirming()];
  for (let i = 0; i < 4; i++) {
    w.monitor.failed();
    seen.push(w.monitor.isConfirming());
  }
  w.monitor.answered();
  seen.push(w.monitor.isConfirming());
  assert.deepEqual(seen, [false, true, true, false, false, false]);
}

console.log('createConnectionMonitor: all checks passed');
