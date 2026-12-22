// Runs hosted_bar.js against a minimal DOM. On a custom domain the node omits
// the access-key buttons (path_handlers.rs `hosted_bar_html`), and the script
// must still wire up everything else.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const SOURCE = readFileSync(
  new URL('./path_handlers/assets/hosted_bar.js', import.meta.url),
  'utf8',
);

function run(missing) {
  const listeners = {};
  const element = (id) => ({
    addEventListener: (type) => {
      listeners[id] = type;
    },
  });
  const document = {
    getElementById: (id) => (missing.includes(id) ? null : element(id)),
    addEventListener: () => {},
  };
  const window = { addEventListener: () => {}, location: {} };
  new Function('document', 'window', SOURCE)(document, window);
  return listeners;
}

for (const missing of [[], ['fnrestore', 'fnnewid']]) {
  test(`the bar wires its controls with [${missing}] absent`, () => {
    const listeners = run(missing);
    for (const id of ['fnacctbtn', 'fnexport', 'fnmigrate', 'fnmigratecopy']) {
      assert.equal(listeners[id], 'click', id);
    }
    for (const id of ['fncopy', 'fnrestore', 'fnnewid']) {
      assert.equal(id in listeners, !missing.includes(id), id);
    }
  });
}
