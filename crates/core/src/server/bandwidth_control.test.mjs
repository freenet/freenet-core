// Node unit tests for the local dashboard bandwidth control helpers and
// refreshScheduler.refreshNow() coordination in home_page/assets/dashboard.js.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = dirname(fileURLToPath(import.meta.url));
const js = readFileSync(
  join(__dirname, 'home_page/assets/dashboard.js'),
  'utf8',
);

function extractBlock(name) {
  const begin = `/* ${name}:BEGIN */`;
  const end = `/* ${name}:END */`;
  const start = js.indexOf(begin);
  const stop = js.indexOf(end);
  assert.ok(start !== -1 && stop > start, `missing ${name} markers`);
  return js.slice(start + begin.length, stop);
}

const bwHelpers = new Function(
  `${extractBlock('bandwidth-control')}\nreturn { formatCustomSpeedInput, parseCustomSpeedInput };`,
)();

const createRefreshScheduler = new Function(
  `${extractBlock('refresh-scheduler')}\nreturn createRefreshScheduler;`,
)();

// 1. formatCustomSpeedInput preserves exact values without lossy rounding.
assert.deepEqual(bwHelpers.formatCustomSpeedInput(0), {
  value: '',
  unit: '1000000',
});
assert.deepEqual(bwHelpers.formatCustomSpeedInput(1_500_000), {
  value: '1.5',
  unit: '1000000',
});
assert.deepEqual(bwHelpers.formatCustomSpeedInput(1_255_000), {
  value: '1255',
  unit: '1000',
});
assert.deepEqual(bwHelpers.formatCustomSpeedInput(15_500), {
  value: '15.5',
  unit: '1000',
});
assert.deepEqual(bwHelpers.formatCustomSpeedInput(250_000), {
  value: '250',
  unit: '1000',
});

// 2. parseCustomSpeedInput validates positive numbers and bounds (10 KB/s..10 GB/s).
assert.deepEqual(bwHelpers.parseCustomSpeedInput('0.5', '1000000'), {
  ok: true,
  bytesPerSec: 500_000,
});
assert.deepEqual(bwHelpers.parseCustomSpeedInput('15.5', '1000'), {
  ok: true,
  bytesPerSec: 15_500,
});
assert.equal(bwHelpers.parseCustomSpeedInput('0', '1000000').ok, false);
assert.equal(bwHelpers.parseCustomSpeedInput('-5', '1000').ok, false);
assert.equal(bwHelpers.parseCustomSpeedInput('9', '1000').ok, false);
assert.equal(bwHelpers.parseCustomSpeedInput('10001', '1000000').ok, false);
assert.equal(bwHelpers.parseCustomSpeedInput('NaN', '1000').ok, false);

// 3. refreshScheduler.refreshNow queues a follow-up when a pre-POST fetch is in flight.
{
  let resolvers = [];
  let timers = new Map();
  let nextTimerId = 1;
  const scheduler = createRefreshScheduler({
    setTimeout(fn, ms) {
      const id = nextTimerId++;
      timers.set(id, { fn, ms });
      return id;
    },
    clearTimeout(id) {
      timers.delete(id);
    },
    refresh() {
      return new Promise((resolve) => {
        resolvers.push(resolve);
      });
    },
    isHidden() {
      return false;
    },
  });

  // Start periodic timer and fire it so a pre-POST refresh is in flight.
  scheduler.scheduleRefresh();
  const [firstTimer] = timers.values();
  timers.clear();
  firstTimer.fn();
  assert.equal(resolvers.length, 1, 'initial periodic fetch in flight');

  // Calling refreshNow while fetch #1 is in flight does NOT overlap fetch #2.
  scheduler.refreshNow();
  assert.equal(resolvers.length, 1, 'must not overlap in-flight fetch');

  const drain = async () => {
    for (let i = 0; i < 4; i++) {
      await new Promise((resolve) => setImmediate(resolve));
    }
  };

  // When stale fetch #1 finishes, queued follow-up fetch #2 starts immediately.
  resolvers.shift()();
  await drain();
  assert.equal(
    resolvers.length,
    1,
    'queued post-POST follow-up fetch must run after in-flight fetch ends',
  );
  assert.equal(
    timers.size,
    0,
    'no spurious timer scheduled while queued follow-up is in flight',
  );

  // Finish fetch #2 and confirm periodic timer is rescheduled.
  resolvers.shift()();
  await drain();
  assert.equal(timers.size, 1, 'periodic timer rescheduled after follow-up');
}

console.log('bandwidth-control: all checks passed');
