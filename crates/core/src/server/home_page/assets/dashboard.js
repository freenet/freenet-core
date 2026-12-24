/* Theme is a THREE-state PREFERENCE — explicit 'light', explicit 'dark', or no
 * choice — held in localStorage, and separately a TWO-state RESOLVED theme
 * stamped onto `data-theme` for the stylesheet to key off.
 *
 * Keeping those two things apart is the whole design, and conflating them was
 * a real bug in the first version of this change. It resolved the preference
 * into CSS by adding one `prefers-color-scheme` block that redefined the
 * `:root` colour variables, and left the attribute unstamped when there was no
 * explicit choice. But 24 separate rules in style.css key their light styling
 * off `[data-theme='light']` directly, with hardcoded colours rather than
 * those variables — every warning banner, NAT diagnostic, health banner and
 * verdict badge among them. An OS-light operator therefore got light page
 * chrome with dark-locked components on top: `.warning` rendering a bright
 * amber on a pale background, which is harder to read than either theme
 * done properly. (Those per-component light rules have since been folded
 * into theme-aware colour tokens in style.css; stamping still matters for
 * anything keyed on the attribute.)
 *
 * Stamping the RESOLVED value fixes all 24 at once, because they were already
 * written correctly — they were simply never reached. The preference stays in
 * localStorage, so stamping 'dark' for an OS-dark visitor does NOT record a
 * choice they did not make; `effectiveTheme()` reads the store, not the
 * attribute.
 *
 * The `prefers-color-scheme` block stays as the no-JavaScript fallback: it
 * gets the base colours right on its own, which is a partial theme rather than
 * a broken one.
 *
 * Applied inline at the top of the file, before first paint, so the page does
 * not flash the wrong theme on load. */
(function () {
  var pref = null;
  try {
    pref = localStorage.getItem('theme');
  } catch (e) {
    /* localStorage unavailable — resolve from the OS alone */
  }
  var prefersLight = false;
  try {
    prefersLight = !!(
      window.matchMedia &&
      window.matchMedia('(prefers-color-scheme: light)').matches
    );
  } catch (e) {
    /* matchMedia unavailable — treat as no OS preference */
  }
  document.documentElement.setAttribute(
    'data-theme',
    resolveTheme(pref, prefersLight),
  );
  var storedDashTab = null;
  try {
    storedDashTab = sessionStorage.getItem('activeDashTab');
  } catch (e) {
    /* sessionStorage unavailable — resolve from hash or default */
  }
  document.documentElement.setAttribute(
    'data-dash-tab',
    resolveDashboardTab(window.location.hash, storedDashTab),
  );
})();

var dashTabMemory = null;

function dashTabGet() {
  if (dashTabMemory !== null) return dashTabMemory;
  try {
    return sessionStorage.getItem('activeDashTab');
  } catch (e) {
    return null;
  }
}

function dashTabSet(value) {
  dashTabMemory = value;
  try {
    sessionStorage.setItem('activeDashTab', value);
  } catch (e) {
    /* memory copy above is the fallback */
  }
}

/* dash-tab:BEGIN
 *
 * Resolves the top-level dashboard view ('apps' or 'diagnostics'). Extracted
 * verbatim by `dashboard_tabs.test.mjs`. A recognised URL hash always wins
 * over stored session state so deep links like `/#diagnostics` open directly. */
function normalizeDashboardTab(value) {
  if (value === 'diagnostics') return 'diagnostics';
  if (value === 'apps') return 'apps';
  return null;
}

/* A hash names a tab, or a card inside the Diagnostics tab ('#diag-peers'),
 * which has to open that tab or the link would scroll to something hidden. */
function dashboardTabFromHash(hash) {
  if (typeof hash !== 'string') return null;
  var raw = hash.replace(/^#/, '').toLowerCase();
  if (raw.indexOf('diag-') === 0) return 'diagnostics';
  return normalizeDashboardTab(raw);
}

function resolveDashboardTab(hash, storedTab) {
  var fromHash = dashboardTabFromHash(hash);
  if (fromHash) return fromHash;
  var fromStore = normalizeDashboardTab(
    typeof storedTab === 'string' ? storedTab.toLowerCase() : '',
  );
  return fromStore || 'apps';
}
/* dash-tab:END */

/* The theme preference, with an in-memory fallback.
 *
 * `localStorage` throws in some privacy modes. Swallowing that is not harmless
 * here, because `effectiveTheme()` reads the preference back to decide what the
 * NEXT click should do. With a throwing store the read always reported "no
 * preference" and fell through to the OS, so after one click the page was light
 * while the icon still described a dark page, and every further click resolved
 * to the same direction — a toggle that goes one way and then stops, with an
 * icon that contradicts the screen.
 *
 * Mirroring the write in memory makes the control work whether or not the
 * preference can be persisted; only durability across a reload is lost, which
 * is what a browser refusing storage has already decided. Same shape as
 * `tfGet`/`tfSet` for the table filters, for the same reason. */
var themeMemory = null;

function themePrefGet() {
  if (themeMemory !== null) return themeMemory;
  try {
    return localStorage.getItem('theme');
  } catch (e) {
    return null;
  }
}

function themePrefSet(value) {
  themeMemory = value;
  try {
    localStorage.setItem('theme', value);
  } catch (e) {
    /* memory copy above is the fallback */
  }
}

/* theme-resolve:BEGIN
 *
 * Resolves the three-state theme setting. Extracted verbatim by
 * `theme_preference.test.mjs`, so it takes its browser dependencies as
 * parameters rather than reaching for globals — a substring pin cannot tell
 * you whether an explicit choice correctly beats the OS in BOTH directions,
 * which is the part that was previously unrepresentable.
 *
 * `pref` is the STORED preference — 'light', 'dark', or null/absent when the
 * operator has chosen nothing. Deliberately not the stamped `data-theme`
 * attribute: that always holds a resolved value, so feeding it back in would
 * make every visitor look like they had chosen explicitly. */
function resolveTheme(pref, prefersLight) {
  if (pref === 'light' || pref === 'dark') return pref;
  return prefersLight ? 'light' : 'dark';
}
/* theme-resolve:END */

/* What the page is CURRENTLY showing, which is not the same as what was
 * chosen: with no explicit choice the answer comes from the OS, so reading
 * the attribute alone would report "dark" for a light-mode user and make the
 * first toggle click appear to do nothing. */
function effectiveTheme() {
  var prefersLight = false;
  try {
    prefersLight = !!(
      window.matchMedia &&
      window.matchMedia('(prefers-color-scheme: light)').matches
    );
  } catch (e) {
    /* matchMedia unavailable — treat as no OS preference */
  }
  /* Read the PREFERENCE, not the stamped attribute. The attribute now always
     holds a resolved 'light' or 'dark', so reading it back would report every
     visitor as having made an explicit choice and the OS would stop being
     consulted after the first paint. */
  return resolveTheme(themePrefGet(), prefersLight);
}

function updateThemeIcon() {
  var icon = document.getElementById('theme-icon');
  if (!icon) return;
  /* The icon shows the theme you would switch TO, not the current one. */
  icon.textContent =
    effectiveTheme() === 'light'
      ? '\uD83C\uDF19' /* moon = click for dark */
      : '\u2600\uFE0F'; /* sun  = click for light */
}

/* Follow a LIVE OS theme change, while no explicit choice is stored.
 *
 * Needed because the resolved theme is stamped onto `data-theme` at load: the
 * stylesheet's `prefers-color-scheme` block is guarded on the attribute being
 * absent, so once stamped it no longer matches and the page would otherwise
 * ignore the OS until the next reload. Stamping is what makes the 24
 * attribute-keyed component rules work under OS-follow, so the cost of it is
 * this listener.
 *
 * It also keeps the toggle's icon honest. The icon advertises what the NEXT
 * click will do, so an OS flip that changes the page without changing the icon
 * leaves it promising the opposite of what it delivers.
 *
 * Gated on there being no stored preference: an explicit choice must not be
 * overridden by the OS changing underneath it. */
function watchOsTheme() {
  if (!window.matchMedia) return;
  var mq = window.matchMedia('(prefers-color-scheme: light)');
  var onChange = function () {
    var pref = themePrefGet();
    if (pref === 'light' || pref === 'dark') return;
    document.documentElement.setAttribute(
      'data-theme',
      resolveTheme(null, mq.matches),
    );
    updateThemeIcon();
  };
  if (mq.addEventListener) {
    mq.addEventListener('change', onChange);
  } else if (mq.addListener) {
    /* Safari < 14 */
    mq.addListener(onChange);
  }
}

function toggleTheme() {
  var next = effectiveTheme() === 'light' ? 'dark' : 'light';
  document.documentElement.setAttribute('data-theme', next);
  themePrefSet(next);
  updateThemeIcon();
}

/* ── Toast notifications ── */
function toastContainer() {
  var container = document.getElementById('toast-container');
  if (!container) {
    container = document.createElement('div');
    container.id = 'toast-container';
    container.className = 'toast-container';
    document.body.appendChild(container);
  }
  return container;
}

function showToast(msg, opts) {
  var container = toastContainer();
  var t = document.createElement('div');
  t.className = 'toast' + (opts && opts.error ? ' toast-error' : '');
  t.textContent = msg;
  container.appendChild(t);
  setTimeout(
    function () {
      t.style.transition = 'opacity 0.25s';
      t.style.opacity = '0';
      setTimeout(function () {
        if (t.parentNode) t.parentNode.removeChild(t);
      }, 260);
    },
    (opts && opts.duration) || 1600,
  );
}

/* ── Copy contract key to clipboard ── */
function copyToClipboard(text) {
  if (navigator.clipboard && navigator.clipboard.writeText) {
    return navigator.clipboard.writeText(text);
  }
  /* Fallback for older browsers / non-secure contexts */
  return new Promise(function (resolve, reject) {
    try {
      var ta = document.createElement('textarea');
      ta.value = text;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.select();
      var ok = document.execCommand('copy');
      document.body.removeChild(ta);
      ok ? resolve() : reject(new Error('execCommand failed'));
    } catch (e) {
      reject(e);
    }
  });
}

/* ── Sortable tables ── */
function compareCells(a, b, type) {
  if (type === 'num') {
    var na = parseFloat(a);
    var nb = parseFloat(b);
    var aBad = isNaN(na),
      bBad = isNaN(nb);
    if (aBad && bBad) return 0;
    if (aBad) return 1; /* missing values sort to bottom */
    if (bBad) return -1;
    return na - nb;
  }
  return a.localeCompare(b, undefined, { numeric: true, sensitivity: 'base' });
}

function applySort(table, colIndex, dir) {
  var tbody = table.querySelector('tbody');
  if (!tbody) return;
  var ths = table.querySelectorAll('thead th');
  var th = ths[colIndex];
  if (!th) return;
  var type = th.getAttribute('data-sort-type') || 'text';
  var rows = Array.prototype.slice.call(tbody.querySelectorAll('tr'));
  rows.sort(function (r1, r2) {
    var c1 = r1.children[colIndex];
    var c2 = r2.children[colIndex];
    var v1 = c1 ? c1.getAttribute('data-sort') || c1.textContent : '';
    var v2 = c2 ? c2.getAttribute('data-sort') || c2.textContent : '';
    var cmp = compareCells(v1, v2, type);
    return dir === 'desc' ? -cmp : cmp;
  });
  rows.forEach(function (r) {
    tbody.appendChild(r);
  });
  ths.forEach(function (h) {
    h.classList.remove('sort-asc', 'sort-desc');
    h.removeAttribute('aria-sort');
  });
  th.classList.add(dir === 'desc' ? 'sort-desc' : 'sort-asc');
  th.setAttribute('aria-sort', dir === 'desc' ? 'descending' : 'ascending');
}

function sortKey(table) {
  return 'sort:' + (table.getAttribute('data-table-id') || 'tbl');
}

function handleHeaderClick(th) {
  var table = th.closest('table.sortable');
  if (!table) return;
  var ths = Array.prototype.slice.call(table.querySelectorAll('thead th'));
  var idx = ths.indexOf(th);
  if (idx < 0) return;
  var current = th.classList.contains('sort-asc')
    ? 'asc'
    : th.classList.contains('sort-desc')
      ? 'desc'
      : null;
  var dir = current === 'asc' ? 'desc' : 'asc';
  applySort(table, idx, dir);
  try {
    sessionStorage.setItem(sortKey(table), idx + ':' + dir);
  } catch (e) {}
  /* Re-apply the collapse against the NEW order. `applySort` reorders the
     <tr> elements but never touches `style.display`, and the collapse is a
     POSITIONAL cut — "the first 25 rows in current order". Without this the
     display flags stay attached to whichever elements were visible under the
     PREVIOUS order, so sorting a collapsed table showed an arbitrary
     leftover subset re-sorted among itself, not the top 25 of the new sort.
     The count in the status line stayed correct, which is what made it hard
     to notice: the right number of the wrong rows. */
  reapplyTableViewFor(table);
}

/* Find the filter controls governing `table`, if any, and recompute which of
   its rows are visible. */
function reapplyTableViewFor(table) {
  var id = table.getAttribute('data-table-id');
  if (!id) return;
  var wrap = document.querySelector(
    '.table-filter[data-filter-for="' + id + '"]',
  );
  if (wrap) applyTableView(wrap);
}

function restoreSort() {
  document.querySelectorAll('table.sortable').forEach(function (table) {
    try {
      var saved = sessionStorage.getItem(sortKey(table));
      if (!saved) return;
      var parts = saved.split(':');
      var idx = parseInt(parts[0], 10);
      var dir = parts[1] === 'desc' ? 'desc' : 'asc';
      if (!isNaN(idx)) applySort(table, idx, dir);
    } catch (e) {}
  });
}

/* Sort restore reorders rows too, so the collapse must be recomputed after it
   for the same reason as a live header click. `restoreTableFilters` runs
   after `restoreSort` at both call sites, which covers this — but the
   ordering between them is load-bearing, so do not reverse it. */

/* ── Long-table filter + collapse ──────────────────────────────────────
   The peers and subscribed-contracts tables are unbounded: a production
   gateway rendered 210 peer rows, 70% of an 11,780px page, with no way to
   find one row among them. Rather than truncate server-side (which would
   make a filter lie about what it searched), every row is still rendered
   and the table is COLLAPSED to a readable default here, with the filter
   searching the full set and auto-expanding while a query is active.

   State lives in sessionStorage for the same reason sort order does: the
   5s auto-refresh replaces <main> wholesale, so an un-persisted filter
   would be wiped mid-keystroke — worse than not having one. */
var COLLAPSE_ROWS = 25;

function filterKey(id) {
  return 'filter:' + id;
}
function expandKey(id) {
  return 'expand:' + id;
}

/* sessionStorage throws in some privacy modes. The existing `sort:` handling
   swallows that and degrades to "no saved sort", which is harmless. Here it
   would NOT be: `applyTableView` reads the expand flag back immediately after
   writing it, so a swallowed write made "Show all" inert — the click appeared
   to do nothing at all. Mirror every write in memory and read that first, so
   the controls keep working when persistence does not. */
var tfMemory = {};

function tfGet(key) {
  if (Object.prototype.hasOwnProperty.call(tfMemory, key)) return tfMemory[key];
  try {
    return sessionStorage.getItem(key);
  } catch (e) {
    return null;
  }
}

function tfSet(key, value) {
  tfMemory[key] = value;
  try {
    sessionStorage.setItem(key, value);
  } catch (e) {
    /* memory copy above is the fallback */
  }
}

/* tf-search:BEGIN
 *
 * The text a row is matched against. Extracted by `table_filter.test.mjs`.
 *
 * `textContent` alone is NOT enough and that was a real bug: the contracts
 * table renders a 12-character abbreviated key, so pasting a real contract key
 * — the obvious thing to do, and what the copy button beside every row puts on
 * the clipboard — matched nothing at all.
 *
 * The extra text comes from `data-copy` ONLY, and the narrowness is
 * deliberate. `data-copy` holds the full form of the value the cell
 * abbreviates, so matching it can only ever surface a row for a reason the
 * user can see. The two neighbouring attributes both look tempting and are
 * both wrong: `data-sort` carries raw sort keys that differ from the display
 * (`data-sort="1048576"` renders as "1.0 MB", `data-sort="{state_rank}"` as a
 * badge), and `title` carries prose — every contract row has a copy button
 * titled "Copy contract key", so including it would make the query "key"
 * match every row in the table. Both would surface rows for reasons invisible
 * on screen, which is worse than not matching at all: the user cannot tell
 * why the row is there. */
function rowSearchText(textContent, attrValues) {
  var parts = [textContent || ''];
  for (var i = 0; i < attrValues.length; i++) {
    if (attrValues[i]) parts.push(attrValues[i]);
  }
  return parts.join(' ').toLowerCase();
}

/* Decide which row indices are visible. Pure so it can be tested without a
 * DOM: `matches` is the per-row predicate result in current table order.
 *
 * Separated from the DOM application because the collapse is a POSITIONAL cut
 * over the CURRENT order, which is what made the post-sort bug possible — the
 * decision and the elements it was baked into could drift apart. */
function visibleRowFlags(matches, showAll, cap) {
  var out = [];
  var shown = 0;
  for (var i = 0; i < matches.length; i++) {
    if (!matches[i]) {
      out.push(false);
      continue;
    }
    shown++;
    out.push(showAll || shown <= cap);
  }
  return out;
}
/* tf-search:END */

function applyTableView(wrap) {
  var id = wrap.getAttribute('data-filter-for');
  var table = document.querySelector('table[data-table-id="' + id + '"]');
  if (!table) return;
  var tbody = table.querySelector('tbody');
  if (!tbody) return;
  var input = wrap.querySelector('.tf-input');
  var status = wrap.querySelector('.tf-status');
  var toggle = wrap.querySelector('.tf-toggle');

  var q = (input && input.value ? input.value : '').trim().toLowerCase();
  var expanded = tfGet(expandKey(id)) === '1';
  /* A query implies "show me everything that matches", so filtering
     overrides the collapse rather than fighting it. */
  var showAll = expanded || q.length > 0;

  var rows = Array.prototype.slice.call(tbody.querySelectorAll('tr'));
  var matches = rows.map(function (r) {
    if (q.length === 0) return true;
    /* Fold in the full values the cell text abbreviates. See rowSearchText
       for why this is data-copy alone and not title or data-sort. */
    var attrs = [];
    var withCopy = r.querySelectorAll('[data-copy]');
    for (var i = 0; i < withCopy.length; i++) {
      attrs.push(withCopy[i].getAttribute('data-copy'));
    }
    return rowSearchText(r.textContent, attrs).indexOf(q) !== -1;
  });
  var flags = visibleRowFlags(matches, showAll, COLLAPSE_ROWS);
  var matched = 0;
  rows.forEach(function (r, i) {
    if (matches[i]) matched++;
    r.style.display = flags[i] ? '' : 'none';
  });

  var total = rows.length;
  var shown = showAll ? matched : Math.min(matched, COLLAPSE_ROWS);
  if (status) {
    if (q.length > 0) {
      status.textContent =
        'Showing ' +
        shown +
        ' of ' +
        matched +
        ' matching (' +
        total +
        ' total)';
    } else if (showAll) {
      status.textContent = 'Showing all ' + total;
    } else {
      status.textContent = 'Showing ' + shown + ' of ' + total;
    }
  }
  if (toggle) {
    /* While a query is active the collapse is not in force, so offering to
       toggle it would be a control that does nothing. */
    toggle.hidden = q.length > 0 || total <= COLLAPSE_ROWS;
    toggle.textContent = expanded ? 'Show fewer' : 'Show all ' + total;
    toggle.setAttribute('aria-expanded', expanded ? 'true' : 'false');
  }
}

function applyAllTableViews() {
  document.querySelectorAll('.table-filter').forEach(applyTableView);
}

function restoreTableFilters(focusState) {
  document.querySelectorAll('.table-filter').forEach(function (wrap) {
    var id = wrap.getAttribute('data-filter-for');
    var input = wrap.querySelector('.tf-input');
    if (input) {
      input.value = tfGet(filterKey(id)) || '';
      /* Restoring the VALUE alone is not enough: the refresh replaces <main>,
         destroying the element the caret was in, so the next keystroke after a
         refresh goes nowhere and the user has to click back into the box —
         every five seconds, while typing. Put focus and the caret back too,
         but ONLY when the box is on screen.

         Restoring it unconditionally is what made the refresh yank the page:
         focus() scrolls the element into view, the box sits at the TOP of a
         card whose table can be thousands of pixels tall, so a user who
         filtered and then scrolled down to read the matches was thrown back
         every five seconds. Measured: scrollY 3000 -> 231.

         Suppressing that scroll turned out not to be portable for a text
         field. (For links and buttons it is: see restoreMainFocus.)
         `preventScroll` is honoured by Chromium and Firefox, but WebKit still
         scrolls to the caret, and neither a synchronous scroll reassignment nor one on the next animation frame
         beat WebKit's deferred scroll-into-view — it still landed on 1341,
         deterministically, once the test stopped racing it.

         So gate on visibility instead, which needs no engine cooperation: if
         the box was already FULLY in the viewport, focusing it cannot scroll
         anywhere. Full containment is required — see isInViewport; a
         half-visible box is still scrolled into view on focus. If it is off screen the user is reading rows rather than
         typing, and silently stealing focus back to an input they cannot see
         is not the behaviour to want anyway. */
      if (focusState && focusState.id === id && focusState.visible) {
        input.focus({ preventScroll: true });
        try {
          /* Unreachable today and kept deliberately: the control is
             `type="search"` (cards.rs), where setSelectionRange is supported
             in every engine. It throws on `email` and `number`, so this catch
             is here only so that changing the input's type stays a cosmetic
             change rather than one that breaks the refresh. */
          input.setSelectionRange(focusState.start, focusState.end);
        } catch (e) {
          /* leave the caret wherever focus() put it */
        }
      }
    }
    applyTableView(wrap);
  });
}

/* Is the element FULLY within the viewport? Used to decide whether restoring
   focus is safe — see the comment at the focus() call.
 *
 * Containment, not intersection, and the difference is the whole point. The
 * browser scrolls a focused element into view unless it is ENTIRELY visible,
 * so a box with only its top half on screen still gets scrolled — and WebKit
 * ignores `preventScroll` for a text field, so nothing stops it there. An
 * intersection test (`bottom > 0 && top < h`) would call that box "visible", let the focus
 * through, and reintroduce the jump for the partial-visibility band. It would
 * also make the claim at the focus() call ("focusing it cannot scroll
 * anywhere") false, which is how the bug would survive review: the comment
 * would still read as correct.
 *
 * The cost of being strict is that a box straddling the viewport edge loses
 * focus on refresh, which is the same outcome as a box fully off screen and
 * is the safe direction to err. */
function isInViewport(el) {
  if (!el || typeof el.getBoundingClientRect !== 'function') return false;
  var r = el.getBoundingClientRect();
  var h = window.innerHeight || document.documentElement.clientHeight;
  var w = window.innerWidth || document.documentElement.clientWidth;
  /* One pixel of slack. Sub-pixel layout routinely leaves a box that is
     visually flush with an edge reporting a fractional overflow — measured
     `bottom: 700.4` against a 700px viewport for a box the browser itself had
     just scrolled fully into view. An exact comparison calls that "not
     contained", drops the focus restore, and the caret is lost for a box the
     user can see perfectly well. The browsers round too. */
  var slack = 1;
  return (
    r.top >= -slack &&
    r.left >= -slack &&
    r.bottom <= h + slack &&
    r.right <= w + slack
  );
}

/* Which filter box had focus, and where the caret was, so the refresh can put
   it back. Read BEFORE the <main> swap; the element does not survive it. */
function captureFilterFocus() {
  var el = document.activeElement;
  if (!el || !el.classList || !el.classList.contains('tf-input')) return null;
  var wrap = el.closest('.table-filter');
  if (!wrap) return null;
  return {
    id: wrap.getAttribute('data-filter-for'),
    start: el.selectionStart,
    end: el.selectionEnd,
    /* Measured on the OLD element, before the swap. Measuring the fresh one
       instead races layout: right after the innerHTML write WebKit
       intermittently reports an off-screen rect, which suppressed the focus
       restore on ~3 runs in 10. The old element is also the more faithful
       question to ask — "could the user see the box they were typing in?" —
       and the replacement occupies the same position. */
    visible: isInViewport(el),
  };
}

/* ── Keeping the reader's place across a refresh ──
   The refresh replaces every element in <main>, so focus is kept by describing
   the focused element, then focusing the element in the new content that fits
   the same description. Filter boxes are handled above, because they also
   have a caret. */

/* What stays the same about an element from one refresh to the next: its tag,
   the nearest named container, and the value it acts on. Something that acts
   on no value (a column header, the import button) is described by its
   classes, without the ones that only show its current state. */
function focusKey(el) {
  var scope =
    el.parentElement &&
    el.parentElement.closest(
      '[id], [data-table-id], [data-filter-for], .diag-jump, .counter-notes',
    );
  var parts = [
    el.localName,
    scope
      ? scope.id ||
        scope.getAttribute('data-table-id') ||
        scope.getAttribute('data-filter-for') ||
        scope.className
      : '',
  ];
  var named = [
    'id',
    'href',
    'data-copy',
    'data-addr',
    'data-bw-cap',
    'data-telemetry-choice',
  ].filter(function (name) {
    return el.hasAttribute(name);
  });
  if (named.length > 0) {
    named.forEach(function (name) {
      parts.push(name + '=' + el.getAttribute(name));
    });
  } else {
    el.classList.forEach(function (name) {
      if (name !== 'copied' && name !== 'bw-preset-active') parts.push(name);
    });
  }
  return parts.join('\n');
}

function elementsWithFocusKey(tag, key) {
  return Array.prototype.filter.call(
    document.querySelectorAll('main ' + tag),
    function (el) {
      return focusKey(el) === key;
    },
  );
}

/* Describe the focused element, or return null if it is not in <main>. Two
   elements can share a description (the two column headers of one table), so
   the position among those is part of it. */
function captureMainFocus() {
  var el = document.activeElement;
  if (!el || !el.closest('main *') || el.classList.contains('tf-input')) {
    return null;
  }
  var key = focusKey(el);
  return {
    tag: el.localName,
    key: key,
    index: elementsWithFocusKey(el.localName, key).indexOf(el),
  };
}

/* Focus stays lost if the element is gone or hidden, for example the row of a
   peer that disconnected or fell out of a collapsed table: moving to a
   neighbour would put a different action under the reader's Enter key. */
function restoreMainFocus(saved) {
  if (!saved) return;
  var el = elementsWithFocusKey(saved.tag, saved.key)[saved.index];
  if (!el) return;
  /* Reading its size makes the browser lay out the new content. Firefox lets a
     wide table's scroll area take focus only once it knows that it scrolls. */
  el.getBoundingClientRect();
  el.focus({ preventScroll: true });
}

/* Is any text selected that the reader can see in `root`? Text stays selected
   when a tab, a row or a <details> hides it, and must not hold up the refresh
   then. A selection can also cross a hidden panel on its way to the edge of a
   visible one, or cover only blank space. So look for a selected character in
   text that is on screen. The first check is for a closed <details>, whose
   content can still have a size. */
function hasVisibleSelection(root) {
  var sel = window.getSelection();
  if (!sel || sel.isCollapsed || sel.toString().trim() === '') return false;
  for (var i = 0; i < sel.rangeCount; i++) {
    var range = sel.getRangeAt(i);
    var texts = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
    while (texts.nextNode()) {
      var text = texts.currentNode;
      if (!range.intersectsNode(text)) continue;
      var from = text === range.startContainer ? range.startOffset : 0;
      var to = text === range.endContainer ? range.endOffset : text.length;
      if (
        text.data.slice(from, to).trim() !== '' &&
        text.parentElement.getClientRects().length > 0
      ) {
        return true;
      }
    }
  }
  return false;
}

/* While text is selected the page stops updating, so say so. The status region
   is added empty when the page loads, because screen readers announce text that
   appears in a region they already know. */
function addPausedRegion() {
  var region = document.createElement('div');
  region.id = 'refresh-paused';
  region.setAttribute('role', 'status');
  toastContainer().appendChild(region);
}

function setPausedNotice(paused) {
  var region = document.getElementById('refresh-paused');
  if (!region || paused === region.hasChildNodes()) return;
  region.textContent = '';
  if (!paused) return;
  var notice = document.createElement('div');
  notice.className = 'toast';
  notice.textContent = 'Updates paused while text is selected';
  region.appendChild(notice);
}

/* How far each wide table is scrolled sideways. The refresh puts it back to
   zero, which on a phone would leave a focused column header off screen. */
function captureTableScroll() {
  var saved = {};
  document.querySelectorAll('main .table-wrap').forEach(function (wrap) {
    var table = wrap.querySelector('table[data-table-id]');
    if (table) saved[table.getAttribute('data-table-id')] = wrap.scrollLeft;
  });
  return saved;
}

function restoreTableScroll(saved) {
  document.querySelectorAll('main .table-wrap').forEach(function (wrap) {
    var table = wrap.querySelector('table[data-table-id]');
    var left = table && saved[table.getAttribute('data-table-id')];
    if (left) wrap.scrollLeft = left;
  });
}

/* ── Dialogs ── */

/* Keep Tab inside the open dialog. Every step is made here and none is left to
   the browser: Safari on macOS skips buttons by default, so its own next step
   can leave the dialog from a control that is not the last. Focus can also be
   on nothing, after a click on the dialog's text; Tab then starts at an end. */
function trapTab(ev, modal) {
  ev.preventDefault();
  var controls = Array.prototype.filter.call(
    modal.querySelectorAll('a[href], button, input, select, textarea'),
    function (el) {
      return !el.disabled && el.getClientRects().length > 0;
    },
  );
  if (controls.length === 0) return;
  var at = controls.indexOf(document.activeElement);
  var next = ev.shiftKey ? (at === -1 ? 0 : at) - 1 : at + 1;
  controls[(next + controls.length) % controls.length].focus();
}

/* Enable a dialog button again after its request failed. Disabling it dropped
   its focus, so give that back unless the reader has moved on. */
function enableAgain(button) {
  if (!button) return;
  button.disabled = false;
  var active = document.activeElement;
  if (!active || active === document.body) button.focus();
}

/* Hide a dialog and return focus to the button that opened it. The button is
   looked up now, because a refresh may have replaced the one that was used. A
   dialog that is already hidden must not take focus: an import can finish
   after the reader closed its dialog and moved on. */
function hideDialog(modal, openerSelector) {
  if (!modal || modal.hidden) return;
  modal.hidden = true;
  var opener = document.querySelector(openerSelector);
  if (opener) opener.focus({ preventScroll: true });
}

function handleFilterInput(input) {
  var wrap = input.closest('.table-filter');
  if (!wrap) return;
  tfSet(filterKey(wrap.getAttribute('data-filter-for')), input.value);
  applyTableView(wrap);
}

function handleFilterToggle(btn) {
  var wrap = btn.closest('.table-filter');
  if (!wrap) return;
  var id = wrap.getAttribute('data-filter-for');
  var expanded = tfGet(expandKey(id)) === '1';
  tfSet(expandKey(id), expanded ? '0' : '1');
  applyTableView(wrap);
}

/* ── Update-available check (GitHub releases, cached 12h) ── */
function compareSemver(a, b) {
  var pa = String(a)
    .replace(/^v/, '')
    .split(/[.\-+]/);
  var pb = String(b)
    .replace(/^v/, '')
    .split(/[.\-+]/);
  var n = Math.max(pa.length, pb.length);
  for (var i = 0; i < n; i++) {
    var na = parseInt(pa[i], 10);
    var nb = parseInt(pb[i], 10);
    if (isNaN(na) && isNaN(nb)) {
      var s = (pa[i] || '').localeCompare(pb[i] || '');
      if (s !== 0) return s;
      continue;
    }
    if (isNaN(na)) return -1;
    if (isNaN(nb)) return 1;
    if (na !== nb) return na - nb;
  }
  return 0;
}

function showUpdateBadge(latestTag) {
  var el = document.getElementById('update-badge');
  if (!el) return;
  el.textContent = 'Update: v' + String(latestTag).replace(/^v/, '');
  el.title =
    'A newer Freenet release is available — click to view release notes';
  el.hidden = false;
}

/* Update-check core, extracted so the caching/back-off state machine can be
   driven under Node by update_check.test.mjs. All browser dependencies are
   injected, so this stays free of direct window/document/fetch references —
   keep it that way, and keep it bracketed by the markers.

   Invariants (tested behaviorally in update_check.test.mjs):
   - a fresh SUCCESS within TTL_MS is served from cache with no request;
   - a FAILURE is remembered and suppresses further requests for FAIL_TTL_MS
     (#5102: previously only success was cached, so a rate-limited browser
     re-requested on every single page load — knocking hardest exactly while
     the IP was already being refused);
   - the failure window expires, so a limited client recovers on its own;
   - a 200 carrying no usable tag counts as a failure, so a malformed
     response cannot drive a per-reload retry loop;
   - the badge is shown only when the fetched tag is strictly newer. */
/* update-check:BEGIN */
function createUpdateChecker(deps) {
  var TTL_MS = 12 * 60 * 60 * 1000;
  var FAIL_TTL_MS = 60 * 60 * 1000;

  function readCache() {
    try {
      var raw = deps.getItem('freenet-update-check');
      return raw ? JSON.parse(raw) : null;
    } catch (e) {
      return null;
    }
  }

  function write(entry) {
    try {
      deps.setItem('freenet-update-check', JSON.stringify(entry));
    } catch (e) {
      /* storage unavailable (private mode / quota) — degrade to no caching */
    }
  }

  /* Returns a promise so callers/tests can await settling; the production
     caller ignores it. */
  function check(current) {
    if (!current || current === '?') return Promise.resolve('skipped');
    var now = deps.now();
    var cached = readCache();

    if (
      cached &&
      cached.tag &&
      cached.checkedAt &&
      now - cached.checkedAt < TTL_MS
    ) {
      if (deps.compareSemver(cached.tag, current) > 0)
        deps.showBadge(cached.tag);
      return Promise.resolve('cached');
    }
    /* Back off after a failed check. GitHub's core limit resets hourly, so one
       retry per hour per browser is both polite and enough to recover without
       the user doing anything. */
    if (cached && cached.failedAt && now - cached.failedAt < FAIL_TTL_MS) {
      return Promise.resolve('backoff');
    }

    var rememberFailure = function () {
      write({ failedAt: now });
      return 'failed';
    };

    return deps
      .fetchLatest()
      .then(function (data) {
        var tag = data && data.tag_name;
        if (!tag) return rememberFailure();
        write({ tag: tag, checkedAt: now });
        if (deps.compareSemver(tag, current) > 0) deps.showBadge(tag);
        return 'fetched';
      })
      .catch(function (e) {
        /* Network blocked / GitHub rate-limited (403/429) — go quiet for
           FAIL_TTL_MS rather than retrying on every page load. Keep the debug
           line: it is the only client-side signal for a silently missing badge,
           and its sibling checkVersionMismatch() still logs one. */
        deps.onError(e);
        return rememberFailure();
      });
  }

  return { check: check };
}
/* update-check:END */

function checkForUpdate() {
  var badge = document.getElementById('version-badge');
  if (!badge) return;
  /* This check must stay on api.github.com — unlike the node's own poll it
     runs in a browser, and the quota-free github.com redirect sends no CORS
     headers so fetch() cannot read it. It therefore spends from the same
     60/hr per-IP REST budget, shared with every other machine behind the same
     NAT/CGNAT or VPN exit — hence the failure back-off above. */
  var checker = createUpdateChecker({
    now: function () {
      return Date.now();
    },
    getItem: function (k) {
      return localStorage.getItem(k);
    },
    setItem: function (k, v) {
      localStorage.setItem(k, v);
    },
    compareSemver: compareSemver,
    showBadge: showUpdateBadge,
    onError: function (e) {
      console.debug('Update check failed:', e);
    },
    fetchLatest: function () {
      return fetch(
        'https://api.github.com/repos/freenet/freenet-core/releases/latest',
        { headers: { Accept: 'application/vnd.github+json' } },
      ).then(function (r) {
        if (!r.ok) throw new Error('HTTP ' + r.status);
        return r.json();
      });
    },
  });
  checker.check(badge.getAttribute('data-version') || '');
}

/* A version string is "known" when it is non-empty and not the '?'
   placeholder the homepage uses before a node snapshot exists.
   Mirrors version_is_known() in home_page.rs — keep both in sync. */
function versionIsKnown(v) {
  return !!v && v !== '?';
}

/* Show the stale-assets banner iff both the asset version (baked into this
   served page at compile time) and the live runtime version are known and
   differ. Mirrors should_show_version_banner() in home_page.rs. The point
   of comparing against a LIVE fetch (not the rendered data-version) is to
   catch the #4289 case: the browser is holding a cached page emitted by an
   old binary while a newer binary is now answering requests. */
function checkVersionMismatch() {
  var banner = document.getElementById('version-mismatch-banner');
  if (!banner) return;
  var assetVersion = banner.getAttribute('data-asset-version') || '';
  if (!versionIsKnown(assetVersion)) return;
  fetch('/v1/version', { headers: { Accept: 'application/json' } })
    .then(function (r) {
      if (!r.ok) throw new Error('HTTP ' + r.status);
      return r.json();
    })
    .then(function (data) {
      var runtimeVersion = data && data.version;
      if (!versionIsKnown(runtimeVersion)) return;
      if (runtimeVersion !== assetVersion) {
        banner.textContent =
          'Asset version ' +
          assetVersion +
          ' ≠ node version ' +
          runtimeVersion +
          ' — this page is stale, refresh to load the current version.';
        banner.hidden = false;
      } else {
        /* Versions agree (e.g. after a refresh fixed the staleness). */
        banner.hidden = true;
      }
    })
    .catch(function (e) {
      /* Endpoint unreachable / node mid-startup — don't show a spurious banner. */
      console.debug('Version check failed:', e);
    });
}

/* Tab switching for per-operation-type charts */
function switchTab(el) {
  var tabId = el.getAttribute('data-tab');
  /* Deactivate all tabs and panels in this group */
  var group = el.closest('.tab-group');
  if (!group) return;
  group.querySelectorAll('.tab-label').forEach(function (t) {
    t.classList.remove('tab-active');
  });
  group.querySelectorAll('.tab-panel').forEach(function (p) {
    p.classList.remove('tab-panel-active');
  });
  /* Activate selected */
  el.classList.add('tab-active');
  var panel = group.querySelector('#panel-' + tabId);
  if (panel) panel.classList.add('tab-panel-active');
  /* Remember active tab for auto-refresh persistence */
  try {
    sessionStorage.setItem('activeOpTab', tabId);
  } catch (e) {}
}

/* ── Import data (.fnsx) modal ──
   The receiving end of #4592: a user who exported a `freenet-data.fnsx` bundle
   from a hosted "try Freenet" server uploads it here to import their delegate
   secrets into THIS local peer via `POST /v1/import`. The modal lives outside
   <main> (see home.html) so the 5s auto-refresh never wipes it. */
function setImportStatus(msg, isError) {
  var el = document.getElementById('import-status');
  if (!el) return;
  el.textContent = msg || '';
  el.classList.toggle('import-status-error', !!isError);
}

function updateImportKeyLabel() {
  var kind = document.getElementById('import-key-kind');
  var label = document.getElementById('import-key-label');
  var input = document.getElementById('import-key');
  var isPass = kind && kind.value === 'passphrase';
  if (label) label.textContent = isPass ? 'Passphrase' : 'Access key';
  if (input)
    input.placeholder = isPass
      ? 'Enter your passphrase'
      : 'Paste your access key';
}

function openImportModal() {
  var modal = document.getElementById('import-modal');
  if (!modal) return;
  setImportStatus('', false);
  updateImportKeyLabel();
  modal.hidden = false;
  var file = document.getElementById('import-file');
  if (file) file.focus();
}

function closeImportModal() {
  var modal = document.getElementById('import-modal');
  if (!modal) return;
  hideDialog(modal, '.import-open-btn');
  /* Clear the secret key (and the rest of the form) from the DOM on close. */
  var key = document.getElementById('import-key');
  if (key) key.value = '';
  var file = document.getElementById('import-file');
  if (file) file.value = '';
  var overwrite = document.getElementById('import-overwrite');
  if (overwrite) overwrite.checked = false;
  setImportStatus('', false);
}

function runImport() {
  var fileInput = document.getElementById('import-file');
  var keyInput = document.getElementById('import-key');
  var kindSel = document.getElementById('import-key-kind');
  var overwrite = document.getElementById('import-overwrite');
  var submit = document.getElementById('import-submit');

  var file = fileInput && fileInput.files && fileInput.files[0];
  if (!file) {
    setImportStatus('Choose a .fnsx file to import.', true);
    return;
  }
  var key = keyInput ? keyInput.value.trim() : '';
  if (!key) {
    setImportStatus('Enter the key that protects the bundle.', true);
    return;
  }

  var headers = {
    'X-Freenet-Bundle-Key': key,
    'X-Freenet-Bundle-Key-Kind': kindSel ? kindSel.value : 'token',
  };
  if (overwrite && overwrite.checked) {
    headers['X-Freenet-Import-Overwrite'] = 'true';
  }

  if (submit) submit.disabled = true;
  setImportStatus('Importing…', false);

  /* POST the raw file bytes as the body (application/octet-stream, NOT
     multipart) — /v1/import reads the body verbatim. The browser attaches an
     Origin header to this same-origin POST, which the import gate requires
     (loopback + trusted dashboard origin, no per-contract token). */
  fetch('/v1/import', { method: 'POST', headers: headers, body: file })
    .then(function (r) {
      return r.text().then(function (body) {
        return { ok: r.ok, status: r.status, body: body };
      });
    })
    .then(function (res) {
      enableAgain(submit);
      if (res.ok) {
        var imported = 0;
        var skipped = 0;
        try {
          var data = JSON.parse(res.body);
          imported = data.imported || 0;
          skipped = (data.skipped && data.skipped.length) || 0;
        } catch (e) {
          /* A 200 with an unparseable body still means success. */
        }
        var msg =
          'Imported ' + imported + (imported === 1 ? ' secret' : ' secrets');
        if (skipped) msg += ', ' + skipped + ' skipped (already present)';
        closeImportModal();
        showToast(msg);
      } else {
        /* Non-2xx bodies are plain, non-secret reason strings from the
           endpoint (wrong-key 422, forbidden 403, too-large 413, ...). */
        var reason = (res.body || '').trim();
        setImportStatus(
          reason || 'Import failed (HTTP ' + res.status + ')',
          true,
        );
      }
    })
    .catch(function (e) {
      enableAgain(submit);
      setImportStatus(
        'Import failed: ' + (e && e.message ? e.message : 'network error'),
        true,
      );
    });
}

/* ── Auto-refresh scheduler (extracted for Node unit tests) ──
   The scheduling state machine is deliberately self-contained: every browser
   dependency (timers, the actual fetch/DOM-swap refresh, visibility state) is
   injected via `deps`, so dashboard_refresh.test.mjs can extract this factory
   verbatim (between the refresh-scheduler:BEGIN/END markers) and drive it
   under Node with fake timers. Keep it free of direct references to
   window/document, and keep it bracketed by those markers.

   Invariants (tested behaviorally in dashboard_refresh.test.mjs):
   - one fetch at a time: refreshDashboard() is a no-op while a refresh is
     in flight (refreshInFlight guard);
   - the poll chain never forks: refreshTimer is reset to null the moment its
     setTimeout callback fires, so a concurrent clearTimeout(refreshTimer)
     can never silently no-op against an already-spent timer id;
   - hidden tabs poll at HIDDEN_REFRESH_MS, visible tabs at
     VISIBLE_REFRESH_MS (#3353), and becoming visible refreshes immediately
     unless a refresh is already running (then it just reschedules);
   - a hidden tab whose last refresh failed retries at VISIBLE_REFRESH_MS
     until the outage is confirmed or over, so that its title and icon change
     sooner (browsers may still slow the timers of a long-hidden tab).
     createConnectionMonitor limits this to two quick retries per outage. */
/* refresh-scheduler:BEGIN */
function createRefreshScheduler(deps) {
  var VISIBLE_REFRESH_MS = 5000;
  var HIDDEN_REFRESH_MS = 60000;
  var refreshTimer = null;
  /* Guards against a second concurrent refreshDashboard() chain: without
     this, a visibilitychange->visible event racing against an in-flight
     timer-triggered fetch would clearTimeout() an id that already fired
     (a no-op) and then kick off a second .finally(scheduleRefresh) chain,
     breaking the "one fetch at a time" invariant. */
  var refreshInFlight = false;
  var refreshQueued = false;

  function currentRefreshInterval() {
    return deps.isHidden() && !deps.isConfirmingOutage()
      ? HIDDEN_REFRESH_MS
      : VISIBLE_REFRESH_MS;
  }

  function refreshDashboard() {
    if (refreshInFlight) {
      /* A fetch is already running (either the timer-driven one or one
         kicked off by a prior visibilitychange) — do nothing so we never
         run two overlapping refresh chains. */
      return Promise.resolve();
    }
    refreshInFlight = true;
    return deps.refresh().then(
      function () {
        refreshInFlight = false;
        if (refreshQueued) {
          refreshQueued = false;
          return refreshDashboard();
        }
      },
      function (err) {
        refreshInFlight = false;
        if (refreshQueued) {
          refreshQueued = false;
          return refreshDashboard();
        }
        throw err;
      },
    );
  }

  function scheduleRefresh() {
    if (refreshTimer !== null) deps.clearTimeout(refreshTimer);
    refreshTimer = deps.setTimeout(function () {
      /* Clear before firing: once this callback runs, the timer id is
         already spent, so leaving refreshTimer set to it would make a
         concurrent clearTimeout(refreshTimer) elsewhere a silent no-op. */
      refreshTimer = null;
      refreshDashboard().finally(scheduleRefresh);
    }, currentRefreshInterval());
  }

  /* Trigger an immediate refresh after a user mutation (e.g. changing the
     upload limit). Coordinates with refreshInFlight so a stale pre-mutation
     fetch already in progress queues a fresh follow-up instead of racing. */
  function refreshNow() {
    if (refreshTimer !== null) {
      deps.clearTimeout(refreshTimer);
      refreshTimer = null;
    }
    if (refreshInFlight) {
      refreshQueued = true;
      return Promise.resolve();
    }
    return refreshDashboard().finally(scheduleRefresh);
  }

  /* When the tab regains visibility, refresh right away instead of waiting
     out whatever remains of the hidden-tab backoff timer, then fall back to
     the normal cadence for the next tick. If a refresh is already in flight
     (e.g. the hidden-tab timer fired just before visibility changed), just
     reschedule at the normal cadence instead of starting a second fetch. */
  function onVisibilityChange() {
    if (deps.isHidden()) return;
    if (refreshTimer !== null) deps.clearTimeout(refreshTimer);
    refreshTimer = null;
    if (refreshInFlight) {
      scheduleRefresh();
      return;
    }
    refreshDashboard().finally(scheduleRefresh);
  }

  return {
    scheduleRefresh: scheduleRefresh,
    onVisibilityChange: onVisibilityChange,
    refreshNow: refreshNow,
  };
}
/* refresh-scheduler:END */

/* Decides when the node counts as not answering. Self-contained, with its
   dependencies injected, so connection_monitor.test.mjs can extract and drive
   it under Node.

   One failed refresh means little (a busy node, a laptop waking up, a quick
   restart), so the loss is reported on the third in a row. In a visible tab
   that is about 15 seconds after a crash and 45 after a hang, or sooner if the
   reader keeps switching to the tab, which refreshes it each time. onLost gets the time of the last
   answer, and of the answer whose numbers are on screen: they differ when
   selected text held back the swap. It and onRecovered each run once per outage,
   which is what keeps a screen reader from hearing the banner again on every
   retry. */
/* connection-monitor:BEGIN */
function createConnectionMonitor(deps) {
  var FAILURES_BEFORE_LOST = 3;
  var failures = 0;
  /* The page itself came from the node, so loading it was an answer. */
  var lastAnswerAt = deps.now();
  var shownAnswerAt = lastAnswerAt;

  return {
    failed: function () {
      failures += 1;
      if (failures === FAILURES_BEFORE_LOST) {
        deps.onLost(lastAnswerAt, shownAnswerAt);
      }
    },
    answered: function () {
      var wasLost = failures >= FAILURES_BEFORE_LOST;
      failures = 0;
      lastAnswerAt = deps.now();
      if (wasLost) deps.onRecovered();
    },
    /* The last answer is now on screen. */
    shown: function () {
      shownAnswerAt = lastAnswerAt;
    },
    isConfirming: function () {
      return failures > 0 && failures < FAILURES_BEFORE_LOST;
    },
  };
}
/* connection-monitor:END */

/* A white cross on a red disc: told apart from the status rabbit by shape, not
   only by colour. */
var LOST_ICON =
  "data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'>" +
  "<circle cx='16' cy='16' r='16' fill='%23c62828'/>" +
  "<path d='M10 10L22 22M22 10L10 22' stroke='white' stroke-width='4' stroke-linecap='round'/></svg>";

/* The "cannot reach the node" banner. Built here rather than in the HTML
   templates because every dashboard page (home, routing, peer, contract and
   their not-found pages) refreshes itself with this script. It goes in at load,
   empty: a screen reader announces text that arrives in a live region it
   already knows. So it is never `hidden`, which would remove it from the
   accessibility tree; style.css collapses it while it is empty. */
function createConnectionBanner() {
  var banner = document.createElement('div');
  banner.id = 'connection-banner';
  banner.className = 'connection-banner';
  banner.setAttribute('role', 'alert');
  var header = document.querySelector('header');
  if (header) header.insertAdjacentElement('afterend', banner);
  return banner;
}

function setTabIcon(href) {
  var icon = document.querySelector('link[rel="icon"]');
  if (!icon) {
    icon = document.createElement('link');
    icon.rel = 'icon';
    document.head.appendChild(icon);
  }
  icon.setAttribute('href', href);
}

/* With the date: the page may sit open for days. */
function formatAnswerTime(ms) {
  return new Date(ms).toLocaleString([], {
    month: 'short',
    day: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
  });
}

function showNodeLost(banner, lastAnswerAt, shownAnswerAt) {
  var since = formatAnswerTime(lastAnswerAt);
  var shown = formatAnswerTime(shownAnswerAt);
  banner.textContent =
    'This page cannot reach the Freenet node. The node last answered ' +
    since +
    ', and the numbers below are from ' +
    (shown === since ? 'then' : shown) +
    '. This page will update by itself when the node answers again.';
  document.title = '\u26A0 Node not responding';
  setTabIcon(LOST_ICON);
  /* "Up 23s" sits above the banner, so "the numbers below" does not cover it. */
  var uptime = document.querySelector('.uptime');
  if (uptime) uptime.textContent = 'Not responding';
}

/* The title, icon and uptime come back with the refresh that ended the outage.
   Only the home page declares an icon, so elsewhere put back a blank one:
   browsers disagree on whether removing the link resets the tab. */
function clearNodeLost(banner) {
  banner.textContent = '';
  setTabIcon('data:,');
}

/* bandwidth-control:BEGIN */
var BW_MIN_BYTES_PER_SEC = 10000;
var BW_MAX_BYTES_PER_SEC = 10000000000;

function formatCustomSpeedInput(currentBytes) {
  if (!Number.isFinite(currentBytes) || currentBytes <= 0) {
    return { value: '', unit: '1000000' };
  }
  if (currentBytes >= 1000000 && currentBytes % 10000 === 0) {
    return {
      value: String(Number((currentBytes / 1000000).toFixed(2))),
      unit: '1000000',
    };
  }
  return {
    value: String(Number((currentBytes / 1000).toFixed(3))),
    unit: '1000',
  };
}

function parseCustomSpeedInput(rawValue, unitMultiplier) {
  var raw = Number(rawValue);
  var mult = Number(unitMultiplier);
  if (
    !Number.isFinite(raw) ||
    raw <= 0 ||
    !Number.isFinite(mult) ||
    mult <= 0
  ) {
    return { ok: false, error: 'Enter a positive speed.' };
  }
  var bytesPerSec = Math.round(raw * mult);
  if (
    bytesPerSec < BW_MIN_BYTES_PER_SEC ||
    bytesPerSec > BW_MAX_BYTES_PER_SEC
  ) {
    return {
      ok: false,
      error: 'Speed must be between 10 KB/s and 10 GB/s.',
    };
  }
  return { ok: true, bytesPerSec: bytesPerSec };
}
/* bandwidth-control:END */

document.addEventListener('DOMContentLoaded', function () {
  /* Reads the EFFECTIVE theme, not the attribute: with no explicit choice the
     page follows the OS, and checking the attribute alone showed a sun icon
     to a light-mode user who was already looking at a light page. */
  updateThemeIcon();
  watchOsTheme();

  /* Top-level dashboard tab switching (Apps default, Diagnostics secondary).
     Lives on `/` only; subpages (/routing, /peer, /contract) lack #dash-panel-apps
     and are untouched. */
  function applyDashboardTab(tab, options) {
    var appsPanel = document.getElementById('dash-panel-apps');
    var diagPanel = document.getElementById('dash-panel-diagnostics');
    if (!appsPanel || !diagPanel) return;
    var prev = document.documentElement.getAttribute('data-dash-tab');
    var resolved = normalizeDashboardTab(tab) || 'apps';
    document.documentElement.setAttribute('data-dash-tab', resolved);
    appsPanel.hidden = resolved !== 'apps';
    diagPanel.hidden = resolved !== 'diagnostics';
    document
      .querySelectorAll('.dash-tab[data-dash-tab]')
      .forEach(function (btn) {
        var active = btn.getAttribute('data-dash-tab') === resolved;
        btn.classList.toggle('dash-tab-active', active);
        btn.setAttribute('aria-selected', active ? 'true' : 'false');
        btn.setAttribute('tabindex', active ? '0' : '-1');
      });
    if (options && options.persist) {
      dashTabSet(resolved);
    }
    if (options && options.updateHash && prev !== resolved) {
      var targetHash = '#' + resolved;
      if (window.location.hash !== targetHash && window.history) {
        try {
          window.history.pushState({ dashTab: resolved }, '', targetHash);
        } catch (e) {
          window.location.hash = targetHash;
        }
      }
    }
  }

  function restoreDashboardTab() {
    var tab = resolveDashboardTab(window.location.hash, dashTabGet());
    applyDashboardTab(tab, { persist: false, updateHash: false });
  }

  var initialHashTab = dashboardTabFromHash(window.location.hash);
  var initialDashTab = resolveDashboardTab(window.location.hash, dashTabGet());
  applyDashboardTab(initialDashTab, {
    persist: initialHashTab !== null,
    updateHash: false,
  });
  if (
    document.getElementById('dash-panel-apps') &&
    window.history &&
    typeof window.history.replaceState === 'function'
  ) {
    try {
      window.history.replaceState(
        { dashTab: initialDashTab },
        '',
        window.location.href,
      );
    } catch (e) {
      /* ignore restricted history environments */
    }
  }

  /* A link to the More counters card also opens it: jumping to a closed
     section would show the reader nothing. */
  function openCountersFor(hash) {
    if (hash.toLowerCase() !== '#diag-counters') return;
    var details = document.getElementById('more-counters');
    if (details) details.open = true;
  }
  openCountersFor(window.location.hash);

  window.addEventListener('hashchange', function () {
    openCountersFor(window.location.hash);
    var raw = window.location.hash.replace(/^#/, '').toLowerCase();
    var fromHash = dashboardTabFromHash(raw);
    if (fromHash) {
      applyDashboardTab(fromHash, { persist: true, updateHash: false });
    } else if (raw === '') {
      var fromState =
        window.history && window.history.state && window.history.state.dashTab
          ? normalizeDashboardTab(window.history.state.dashTab)
          : null;
      applyDashboardTab(fromState || 'apps', {
        persist: true,
        updateHash: false,
      });
    } else {
      restoreDashboardTab();
    }
  });

  window.addEventListener('popstate', function (ev) {
    var fromState =
      ev.state && ev.state.dashTab
        ? normalizeDashboardTab(ev.state.dashTab)
        : null;
    if (fromState) {
      applyDashboardTab(fromState, { persist: true, updateHash: false });
      return;
    }
    var raw = window.location.hash.replace(/^#/, '').toLowerCase();
    var fromHash = dashboardTabFromHash(raw);
    if (fromHash) {
      applyDashboardTab(fromHash, { persist: true, updateHash: false });
    } else if (raw === '') {
      applyDashboardTab('apps', { persist: true, updateHash: false });
    } else {
      restoreDashboardTab();
    }
  });

  var dashNav = document.querySelector('.dash-nav');
  if (dashNav) {
    dashNav.addEventListener('keydown', function (ev) {
      if (ev.altKey || ev.ctrlKey || ev.metaKey || ev.shiftKey) return;
      if (
        ev.key !== 'ArrowLeft' &&
        ev.key !== 'ArrowRight' &&
        ev.key !== 'Home' &&
        ev.key !== 'End'
      ) {
        return;
      }
      var tabs = Array.prototype.slice.call(
        dashNav.querySelectorAll('.dash-tab[data-dash-tab]'),
      );
      var idx = tabs.indexOf(document.activeElement);
      if (idx === -1 || tabs.length === 0) return;
      ev.preventDefault();
      var next;
      if (ev.key === 'Home') {
        next = tabs[0];
      } else if (ev.key === 'End') {
        next = tabs[tabs.length - 1];
      } else if (ev.key === 'ArrowRight') {
        next = tabs[(idx + 1) % tabs.length];
      } else {
        next = tabs[(idx - 1 + tabs.length) % tabs.length];
      }
      next.focus();
      applyDashboardTab(next.getAttribute('data-dash-tab'), {
        persist: true,
        updateHash: true,
      });
    });
  }

  /* Restore active tab after page load / auto-refresh */
  function restoreTab() {
    try {
      var saved = sessionStorage.getItem('activeOpTab');
      if (saved) {
        var tab = document.querySelector(
          '.tab-label[data-tab="' + saved + '"]',
        );
        if (tab) switchTab(tab);
      }
    } catch (e) {}
  }
  restoreTab();
  restoreSort();
  restoreTableFilters();
  checkForUpdate();
  checkVersionMismatch();
  addPausedRegion();

  /* Import modal controls. These elements live OUTSIDE <main> (see home.html),
     so they are stable across auto-refresh and can be bound directly, once. */
  var importCancel = document.getElementById('import-cancel');
  if (importCancel) importCancel.addEventListener('click', closeImportModal);
  var importSubmit = document.getElementById('import-submit');
  if (importSubmit) importSubmit.addEventListener('click', runImport);
  var importKind = document.getElementById('import-key-kind');
  if (importKind) importKind.addEventListener('change', updateImportKeyLabel);
  var importOverlay = document.getElementById('import-modal');
  if (importOverlay) {
    importOverlay.addEventListener('click', function (ev) {
      /* A click on the backdrop (not the card) dismisses the modal. */
      if (ev.target === importOverlay) closeImportModal();
    });
  }
  var importKey = document.getElementById('import-key');
  if (importKey) {
    importKey.addEventListener('keydown', function (ev) {
      if (ev.key === 'Enter') {
        ev.preventDefault();
        runImport();
      }
    });
  }
  var bwUpdateInFlight = false;
  var bwPostInFlight = false;

  function setBwInlineStatus(text, isError) {
    var el = document.getElementById('bw-cap-status');
    if (!el) return;
    el.textContent = text || '';
    if (isError) {
      el.classList.add('error');
    } else {
      el.classList.remove('error');
    }
  }

  function setBwModalStatus(text, isError) {
    var el = document.getElementById('bw-custom-status');
    if (!el) return;
    el.textContent = text || '';
    if (isError) {
      el.classList.add('error');
    } else {
      el.classList.remove('error');
    }
  }

  /* Refresh after the reader changed a setting, so the page shows it. Selected
     text would hold the refresh up, so drop the selection. */
  function showSavedSetting() {
    var main = document.querySelector('main');
    if (main && hasVisibleSelection(main)) {
      window.getSelection().removeAllRanges();
    }
    return refreshScheduler.refreshNow();
  }

  /* The setting buttons are disabled while a change is saved, which drops
     focus from the one just pressed. Give it back unless focus has moved. */
  function returnFocusAfterSave(saved) {
    var active = document.activeElement;
    if (
      (!active || active === document.body) &&
      !document.querySelector('.modal-overlay:not([hidden])')
    ) {
      restoreMainFocus(saved);
    }
  }

  var telemetryUpdateInFlight = false;

  function setTelemetryButtonsDisabled(disabled) {
    document
      .querySelectorAll('[data-telemetry-choice]')
      .forEach(function (btn) {
        btn.disabled = disabled;
      });
  }

  function setTelemetryInlineStatus(msg, isError) {
    ['telemetry-prompt-status', 'telemetry-card-status'].forEach(function (id) {
      var el = document.getElementById(id);
      if (!el) return;
      el.textContent = msg;
      el.classList.toggle('bw-cap-status-error', Boolean(isError));
    });
  }

  function applyTelemetryChoice(enabled) {
    if (telemetryUpdateInFlight) return;
    telemetryUpdateInFlight = true;
    var focusBeforeSave = captureMainFocus();
    setTelemetryButtonsDisabled(true);
    setTelemetryInlineStatus('Saving...', false);
    fetch('/v1/config/telemetry', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ enabled: enabled }),
    })
      .then(function (resp) {
        if (resp.ok) return resp.json();
        return resp.text().then(function (msg) {
          throw new Error(msg || 'Failed to save telemetry setting');
        });
      })
      .then(function (state) {
        setTelemetryInlineStatus('', false);
        if (state && state.restart_required) {
          showToast(
            state.saved_enabled
              ? 'Telemetry enabled. Restart Freenet to apply.'
              : 'Telemetry disabled. Restart Freenet to apply.',
          );
        } else {
          showToast(enabled ? 'Telemetry is On' : 'Telemetry kept off');
        }
        return showSavedSetting();
      })
      .catch(function (err) {
        setTelemetryInlineStatus(err.message || 'Save failed', true);
        showToast(err.message || 'Failed to save telemetry setting', {
          error: true,
        });
      })
      .finally(function () {
        telemetryUpdateInFlight = false;
        setTelemetryButtonsDisabled(false);
        returnFocusAfterSave(focusBeforeSave);
      });
  }

  function setBwPresetsDisabled(disabled) {
    document.querySelectorAll('.bw-preset').forEach(function (btn) {
      btn.disabled = disabled;
    });
  }

  function postBandwidthLimit(bytesPerSec) {
    return fetch('/v1/config/bandwidth-limit', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        upload_cap_bytes_per_sec: bytesPerSec === 0 ? null : bytesPerSec,
      }),
    }).then(function (resp) {
      if (resp.ok) return resp.json();
      return resp.text().then(function (msg) {
        throw new Error(msg || 'Failed to update upload limit');
      });
    });
  }

  function applyBandwidthPreset(bytesPerSec) {
    if (bwUpdateInFlight) return;
    bwUpdateInFlight = true;
    bwPostInFlight = true;
    var focusBeforeSave = captureMainFocus();
    setBwPresetsDisabled(true);
    setBwInlineStatus('Saving...', false);
    postBandwidthLimit(bytesPerSec)
      .then(function () {
        bwPostInFlight = false;
        setBwInlineStatus('', false);
        showToast(
          bytesPerSec === 0 ? 'Upload limit removed' : 'Upload limit updated',
        );
        return showSavedSetting();
      })
      .catch(function (err) {
        bwPostInFlight = false;
        setBwInlineStatus(err.message || 'Update failed', true);
        showToast(err.message || 'Failed to update upload limit', {
          error: true,
        });
      })
      .finally(function () {
        bwPostInFlight = false;
        bwUpdateInFlight = false;
        setBwPresetsDisabled(false);
        returnFocusAfterSave(focusBeforeSave);
      });
  }

  function openBwCustomModal(currentBytes) {
    var modal = document.getElementById('bw-custom-modal');
    var input = document.getElementById('bw-custom-value');
    var unit = document.getElementById('bw-custom-unit');
    if (!modal || !input || !unit) return;
    setBwModalStatus('', false);
    var formatted = formatCustomSpeedInput(currentBytes);
    unit.value = formatted.unit;
    input.value = formatted.value;
    modal.hidden = false;
    input.focus();
  }

  function closeBwCustomModal() {
    if (bwUpdateInFlight) return;
    hideDialog(
      document.getElementById('bw-custom-modal'),
      '.bw-custom-open-btn',
    );
  }

  function submitBwCustomModal() {
    if (bwUpdateInFlight) return;
    var input = document.getElementById('bw-custom-value');
    var unit = document.getElementById('bw-custom-unit');
    var submitBtn = document.getElementById('bw-custom-submit');
    var cancelBtn = document.getElementById('bw-custom-cancel');
    if (!input || !unit) return;
    var parsed = parseCustomSpeedInput(input.value, unit.value);
    if (!parsed.ok) {
      setBwModalStatus(parsed.error, true);
      return;
    }
    bwUpdateInFlight = true;
    if (submitBtn) submitBtn.disabled = true;
    if (cancelBtn) cancelBtn.disabled = true;
    setBwModalStatus('Saving...', false);
    postBandwidthLimit(parsed.bytesPerSec)
      .then(function () {
        bwUpdateInFlight = false;
        closeBwCustomModal();
        showToast('Upload limit updated');
        return showSavedSetting();
      })
      .catch(function (err) {
        setBwModalStatus(err.message || 'Update failed', true);
      })
      .finally(function () {
        bwUpdateInFlight = false;
        enableAgain(submitBtn);
        if (cancelBtn) cancelBtn.disabled = false;
      });
  }

  var bwCustomCancel = document.getElementById('bw-custom-cancel');
  if (bwCustomCancel) {
    bwCustomCancel.addEventListener('click', closeBwCustomModal);
  }
  var bwCustomSubmit = document.getElementById('bw-custom-submit');
  if (bwCustomSubmit) {
    bwCustomSubmit.addEventListener('click', submitBwCustomModal);
  }
  var bwCustomOverlay = document.getElementById('bw-custom-modal');
  if (bwCustomOverlay) {
    bwCustomOverlay.addEventListener('click', function (ev) {
      if (ev.target === bwCustomOverlay) closeBwCustomModal();
    });
  }
  var bwCustomInput = document.getElementById('bw-custom-value');
  if (bwCustomInput) {
    bwCustomInput.addEventListener('keydown', function (ev) {
      if (ev.key === 'Enter') {
        ev.preventDefault();
        submitBwCustomModal();
      }
    });
  }

  document.addEventListener('keydown', function (ev) {
    if (ev.key === 'Tab') {
      var open = document.querySelector('.modal-overlay:not([hidden])');
      if (open) trapTab(ev, open);
      return;
    }
    if (ev.key !== 'Escape') return;
    /* The only way to resume updates from the keyboard after Ctrl+A. */
    if (!document.querySelector('.modal-overlay:not([hidden])')) {
      var main = document.querySelector('main');
      if (main && hasVisibleSelection(main)) {
        window.getSelection().removeAllRanges();
      }
      return;
    }
    var modal = document.getElementById('import-modal');
    if (modal && !modal.hidden) closeImportModal();
    var bwModal = document.getElementById('bw-custom-modal');
    if (bwModal && !bwModal.hidden) closeBwCustomModal();
  });

  /* Delegated click handler \u2014 survives <main> innerHTML swaps from auto-refresh,
       so we don't need to re-bind after each refresh. */
  document.addEventListener('input', function (ev) {
    var tf = ev.target.closest && ev.target.closest('.tf-input');
    if (tf) handleFilterInput(tf);
  });

  document.addEventListener('click', function (ev) {
    /* `hashchange` does not fire when the address already ends in this hash,
       so a second click on the same link is handled here. The browser still
       does the scrolling. */
    var countersLink =
      ev.target.closest && ev.target.closest('a[href="#diag-counters"]');
    if (countersLink) {
      openCountersFor('#diag-counters');
      return;
    }
    var dashTab =
      ev.target.closest && ev.target.closest('.dash-tab[data-dash-tab]');
    if (dashTab) {
      ev.preventDefault();
      applyDashboardTab(dashTab.getAttribute('data-dash-tab'), {
        persist: true,
        updateHash: true,
      });
      return;
    }
    /* The open button is inside <main>, which auto-refresh re-renders, so it
       must be handled via delegation to survive innerHTML swaps. */
    var importOpen = ev.target.closest && ev.target.closest('.import-open-btn');
    if (importOpen) {
      ev.preventDefault();
      openImportModal();
      return;
    }
    var bwCustomOpen =
      ev.target.closest && ev.target.closest('.bw-custom-open-btn');
    if (bwCustomOpen) {
      ev.preventDefault();
      var currentAttr = Number(bwCustomOpen.getAttribute('data-bw-current'));
      openBwCustomModal(Number.isFinite(currentAttr) ? currentAttr : 0);
      return;
    }
    var telemetryBtn =
      ev.target.closest && ev.target.closest('[data-telemetry-choice]');
    if (telemetryBtn) {
      ev.preventDefault();
      applyTelemetryChoice(
        telemetryBtn.getAttribute('data-telemetry-choice') === 'true',
      );
      return;
    }
    var bwPreset =
      ev.target.closest && ev.target.closest('.bw-preset[data-bw-cap]');
    if (bwPreset) {
      ev.preventDefault();
      var capAttr = Number(bwPreset.getAttribute('data-bw-cap'));
      if (Number.isFinite(capAttr) && capAttr >= 0) {
        applyBandwidthPreset(capAttr);
      }
      return;
    }
    /* Same reason as the import button: the filter controls live inside
       <main> and are destroyed by every auto-refresh, so they are handled
       by delegation rather than re-bound. */
    var tfToggle = ev.target.closest && ev.target.closest('.tf-toggle');
    if (tfToggle) {
      ev.preventDefault();
      handleFilterToggle(tfToggle);
      return;
    }
    var copy = ev.target.closest && ev.target.closest('.copy-key');
    if (copy) {
      ev.preventDefault();
      ev.stopPropagation();
      var text = copy.getAttribute('data-copy') || copy.textContent.trim();
      copyToClipboard(text)
        .then(function () {
          showToast('Contract key copied');
          copy.classList.add('copied');
          setTimeout(function () {
            copy.classList.remove('copied');
          }, 900);
        })
        .catch(function () {
          showToast('Copy failed', { error: true });
        });
      return;
    }
    var th = ev.target.closest && ev.target.closest('table.sortable thead th');
    if (th) {
      handleHeaderClick(th);
      return;
    }
  });

  /* Copy a header key (peer ID, public key) and its copy button from a freshly
     fetched page. A page loaded before the node knows its identity shows "?"
     with no button, and the header is outside the <main> swap (#4860). The
     text is written only when it changed, so a selection in it survives. */
  function refreshHeaderKey(doc, id) {
    var next = doc.getElementById(id);
    var shown = document.getElementById(id);
    if (!next || !shown) return;
    if (shown.textContent !== next.textContent)
      shown.textContent = next.textContent;
    var nextBtn = next.nextElementSibling;
    var shownBtn = shown.nextElementSibling;
    var hasNext = !!nextBtn && nextBtn.classList.contains('copy-btn');
    var hasShown = !!shownBtn && shownBtn.classList.contains('copy-btn');
    if (hasNext && !hasShown)
      shown.insertAdjacentHTML('afterend', nextBtn.outerHTML);
    else if (!hasNext && hasShown) shownBtn.remove();
  }

  var connectionBanner = createConnectionBanner();
  var connectionMonitor = createConnectionMonitor({
    now: function () {
      return Date.now();
    },
    onLost: function (lastAnswerAt, shownAnswerAt) {
      showNodeLost(connectionBanner, lastAnswerAt, shownAnswerAt);
    },
    onRecovered: function () {
      clearNodeLost(connectionBanner);
    },
  });

  /* A hung node accepts the request and never replies, and the scheduler waits
     for one refresh before starting the next, so without a limit the page would
     stop refreshing for good. A live node starts its reply well within ten
     seconds. Once it has, the rest gets longer, because a slow link to a remote
     node can need it. */
  var REPLY_TIMEOUT_MS = 10000;
  var DOWNLOAD_TIMEOUT_MS = 60000;

  /* Fetch this page again and tell the monitor how it went. Rejects unless the
     dashboard itself came back (always a 200 with a <main>): a proxy in front of
     a stopped node replies 502 or 504, or with a login page. The monitor hears about it here, not after the swap,
     so that an error in the swap is never mistaken for a silent node. */
  function fetchDashboard() {
    var controller = new AbortController();
    var timer = null;
    function giveUpAfter(ms) {
      clearTimeout(timer);
      timer = setTimeout(function () {
        controller.abort();
      }, ms);
    }
    giveUpAfter(REPLY_TIMEOUT_MS);
    return fetch(window.location.href, {
      cache: 'no-store',
      signal: controller.signal,
    })
      .then(function (r) {
        if (!r.ok) throw new Error('HTTP ' + r.status);
        giveUpAfter(DOWNLOAD_TIMEOUT_MS);
        return r.text();
      })
      .finally(function () {
        clearTimeout(timer);
      })
      .then(function (html) {
        var doc = new DOMParser().parseFromString(html, 'text/html');
        if (!doc.querySelector('main')) throw new Error('not a dashboard page');
        return doc;
      })
      .then(
        function (doc) {
          connectionMonitor.answered();
          return doc;
        },
        function (e) {
          connectionMonitor.failed();
          throw e;
        },
      );
  }

  function refreshHeader(doc) {
    /* Update the tab title (connection state + count, #3509) so a
       backgrounded tab still surfaces the current status at a glance. */
    if (doc.title) document.title = doc.title;
    /* Update header elements (outside <main>) */
    var newUp = doc.querySelector('.uptime');
    var oldUp = document.querySelector('.uptime');
    if (newUp && oldUp) oldUp.textContent = newUp.textContent;
    refreshHeaderKey(doc, 'peer-id');
    refreshHeaderKey(doc, 'pub-key');
    var newBadge = doc.querySelector('#version-badge');
    var oldBadge = document.getElementById('version-badge');
    if (newBadge && oldBadge) {
      oldBadge.textContent = newBadge.textContent;
      var nv = newBadge.getAttribute('data-version');
      if (nv) oldBadge.setAttribute('data-version', nv);
    }
    var newIcon = doc.querySelector('link[rel="icon"]');
    var oldIcon = document.querySelector('link[rel="icon"]');
    if (newIcon && oldIcon)
      oldIcon.setAttribute('href', newIcon.getAttribute('href'));
  }

  /* Auto-refresh: fetch the page and swap dynamic content without a full reload.
       Uses setTimeout chaining (not setInterval) so slow responses don't overlap.

       Refresh cadence follows tab visibility (#3353): a hidden/backgrounded tab
       backs off to a much longer interval since nobody is watching, and polling
       every 5s while backgrounded only burns CPU/battery and spams the local
       node with requests nobody reads. The moment the tab becomes visible again
       we refresh immediately (rather than waiting out the stale timer) so the
       user sees current data right away, then resume the fast cadence.

       Scheduling policy (intervals, in-flight dedup, timer bookkeeping) lives
       in createRefreshScheduler above; this block supplies the browser-real
       dependencies: the fetch + DOM-swap refresh, real timers, and
       document.hidden. */
  function fetchAndSwapDashboard() {
    return fetchDashboard()
      .then(function (doc) {
        var newMain = doc.querySelector('main');
        var oldMain = document.querySelector('main');
        refreshHeader(doc);
        /* Replacing <main> would drop the reader's selection, often in the
           middle of copying an address. Leave it until the next refresh. */
        var paused = !!oldMain && hasVisibleSelection(oldMain);
        setPausedNotice(paused);
        if (paused) {
          checkVersionMismatch();
          return;
        }
        /* Read the caret position BEFORE the innerHTML write on the next line
           destroys the element holding it. */
        var focusBeforeSwap = captureFilterFocus();
        var mainFocusBeforeSwap = captureMainFocus();
        var tableScroll = captureTableScroll();
        /* Which collapsible sections the reader has opened. The swap rebuilds
           them closed, so without this an opened <details> (the /routing
           diagnostics) snapped shut every five seconds. Keyed by id. */
        var openDetails = [];
        document.querySelectorAll('main details[id]').forEach(function (d) {
          if (d.open) openDetails.push(d.id);
        });
        /* Blur BEFORE the swap, so nothing is focused while <main> is being
           replaced.

           Note on where this came from, corrected in #5390. It was added on
           the theory that WebKit re-scrolls a still-focused element into view
           when layout changes, and that this was moving the page before the
           visibility gate below was consulted. The evidence cited for that was
           a CI failure in dashboard-table-filter.spec.ts reporting a jump of
           `-599 -> 715`. That jump turned out to be the TEST's own setup
           racing WebKit's deferred caret reveal, not anything the refresh did:
           it reproduced identically after this blur shipped, and instrumenting
           the swap itself shows `window.scrollY` unchanged across it either
           way.

           So this line is not known to fix anything, and no test detects its
           removal. It is kept because it is harmless and states the intent
           plainly — the swap destroys the focused input a line later anyway —
           but do not treat it as load-bearing, and do not re-add the claim
           that CI proved it was. */
        if (focusBeforeSwap) {
          var active = document.activeElement;
          if (active && typeof active.blur === 'function') active.blur();
        }
        if (newMain && oldMain) oldMain.innerHTML = newMain.innerHTML;
        connectionMonitor.shown();
        openDetails.forEach(function (id) {
          var d = document.getElementById(id);
          if (d) d.open = true;
        });
        /* Restore tab selection, table sort and table filters after the
           content swap. The filter restore is NOT optional here: the swap
           destroys the input element, so without this the box empties and the
           table re-expands roughly every five seconds — which browser
           validation caught and no Rust test could, since they never execute
           this file. */
        restoreDashboardTab();
        restoreTab();
        restoreSort();
        restoreTableFilters(focusBeforeSwap);
        if (bwPostInFlight) {
          setBwPresetsDisabled(true);
          setBwInlineStatus('Saving...', false);
        }
        restoreTableScroll(tableScroll);
        /* Last. An element that is still hidden or disabled cannot take focus,
           and focus() forces a layout: doing it while the tables were still
           expanded moved the page by about 1000px in Chromium despite
           preventScroll. */
        restoreMainFocus(mainFocusBeforeSwap);
        /* Re-check the live runtime version so the stale-assets banner
                 appears (or clears) if the serving process changes while the
                 page stays open. The banner's data-asset-version stays anchored
                 to the originally-loaded page, which is the version we're
                 comparing against. */
        checkVersionMismatch();
      })
      .catch(function (e) {
        console.warn('Dashboard refresh failed:', e);
      });
  }

  var refreshScheduler = createRefreshScheduler({
    setTimeout: function (fn, ms) {
      return setTimeout(fn, ms);
    },
    clearTimeout: function (id) {
      clearTimeout(id);
    },
    refresh: fetchAndSwapDashboard,
    isHidden: function () {
      return document.hidden;
    },
    isConfirmingOutage: connectionMonitor.isConfirming,
  });

  document.addEventListener('selectionchange', function () {
    if (window.getSelection().isCollapsed) setPausedNotice(false);
  });

  document.addEventListener(
    'visibilitychange',
    refreshScheduler.onVisibilityChange,
  );

  refreshScheduler.scheduleRefresh();
});
