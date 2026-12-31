function freenetBridge(authToken, userToken, hostedMode, options) {
  'use strict';
  var LOCAL_API_ORIGIN = location.origin;
  // Custom-domain clean-URL mode. The node passes `options` only when it
  // served this shell on a verified custom domain (shell_page_for in
  // path_handlers.rs); on every other host the call has at most three
  // arguments and both values below stay off. In this mode the address bar
  // shows paths inside the contract (`/about`), not the routing prefix, and a
  // link to another contract leaves for the public origin, because a custom
  // domain serves exactly one contract.
  var CLEAN_URLS = !!(options && options.cleanUrls === true);
  var PUBLIC_ORIGIN =
    options && typeof options.publicOrigin === 'string'
      ? options.publicOrigin
      : null;
  var MAX_CONNECTIONS = 32;
  var iframe = document.getElementById('app');
  // The URL the shell last sent the app's frame to. The frame is navigated
  // with `location.replace` (see navigateFrame), which does not set
  // `iframe.src`, so this is what relative links resolve against.
  var iframeUrl = null;
  var connections = new Map();
  var lastClipboard = 0;
  var lastDownload = 0;
  // Peer-restart recovery signal: the node closes a socket whose auth token is
  // stale (e.g. after a restart wiped its in-memory token map), or a hosted
  // node at its active-user cap refuses a new user (#5773), with the trusted
  // WebSocket application close code 4401 (AUTH_TOKEN_INVALID_CLOSE_CODE in
  // client_events/websocket.rs; matched in isTrustedStaleTokenClose below). It
  // rides the close frame of a socket the shell opened to the node, so a
  // sandboxed contract cannot forge it. Recovery fires when the framed app
  // reopens its WebSocket after the restart and the node rejects the now-stale
  // token with a 4401 close (the 4401 rides that reconnect, NOT the death of
  // the original socket, which just closes when the node goes down); the shell
  // does not poll — it reacts to that close. The app never has to ASK for a
  // reload (this replaces the old, spoofable message-body byte scan), but
  // recovery does depend on the app reconnecting its socket.
  //
  // recoveryReloadTriggered guards against more than one recovery reload from a
  // single document: location.replace navigates away, so any further 4401 closes
  // in the same tick must not stack. The real CROSS-document loop bound is the
  // URL-param cap in reloadUrlCapDecision (fail-closed, storage-independent).
  var recoveryReloadTriggered = false;
  var notifyAffordanceShown = false;
  var notifySnoozedThisSession = false;
  // Fallback consent store for when localStorage is unavailable (private mode),
  // so consent still works for the current session and 'granted' is honest.
  var inMemoryConsent = Object.create(null);
  // Per-tag + global rate limiter for the notification proxy (see the
  // marker-bracketed `makeNotifyRateLimiter` factory below, unit-tested in
  // shell_bridge_notifications.test.mjs). Its rolling global window is
  // persisted per-contract via makeNotifyRateStore so a full page reload can't
  // reset the flood cap (#4849).
  var notifyLimiter = makeNotifyRateLimiter(makeNotifyRateStore());
  // bfcache restore does NOT re-run this IIFE, so a page restored from the
  // back-forward cache keeps its stale in-memory flood-cap window. Resync it
  // from the store on a persisted `pageshow` so a Back-restored contract page
  // can't reset the cap (#4849). The shell's open WebSockets (the proxied
  // app socket and the permission-event socket)
  // usually make it bfcache-ineligible, but this doesn't rely on that.
  window.addEventListener('pageshow', function (e) {
    if (e && e.persisted) notifyLimiter.resync();
  });

  // FAIL CLOSED whenever a HOSTED browser has no usable per-user token (#4381).
  //
  // In hosted mode a browser must ALWAYS operate under its own per-user token;
  // there is no legitimate "hosted browser as anonymous Local" state — that is
  // exactly the shared-namespace contamination we refuse. The backend's
  // permissive no-token -> Local mapping exists for the gate's own first-connect
  // reasons, but the shell enforces per-user for browsers by refusing when it
  // has no token.
  //
  // `userToken` ends up undefined for either reason, and BOTH must fail closed:
  //   - hosted + http: the plaintext-transmit guards (SHELL_USER_TOKEN_JS's
  //     `location.protocol !== 'https:'` early return + the attach-side https
  //     guard) deliberately withhold the token, so it arrives undefined here.
  //   - hosted + https + storage/crypto failure: localStorage unavailable, or
  //     crypto.getRandomValues / setItem throws, so SHELL_USER_TOKEN_JS's catch
  //     returns undefined.
  // Keying off `!userToken` (rather than re-checking the protocol) covers both
  // with one condition. hosted + https + token-minted -> userToken truthy ->
  // operate (per-user), unchanged. Non-hosted -> hostedMode undefined -> false
  // -> inert, unchanged.
  //
  // We do NOT load the app iframe (so it cannot operate on the shared Local
  // namespace) and we render a clear message instead; the WS-open handler
  // below also refuses every connection while in this state, as a second
  // independent barrier.
  var hostedNoToken = hostedMode === true && !userToken;
  if (hostedNoToken) {
    // The token is missing for one of three reasons; tailor the guidance so
    // the user can actually recover instead of hitting a dead end (#4645).
    // `window.origin` serializes to the string "null" for an opaque
    // (sandboxed) origin, which is the tell-tale of the DOMINANT case: this
    // page was opened as a NEW TAB/WINDOW from inside a Freenet app (the
    // browser's "open link in new tab", a middle-click, a right-click menu,
    // window.open, or a target=_blank link) back when such a context INHERITED
    // the app iframe's sandbox: opaque origin, so localStorage throws and the
    // per-user token can't be read. Re-opening the SAME address as a normal
    // top-level tab got a real origin and worked.
    //
    // #5100 removed that cause: the app iframe carries
    // `allow-popups-to-escape-sandbox`, so a tab opened from inside an app is a
    // real top-level document at this origin, and the shell itself is never
    // framed (X-Frame-Options: DENY). This branch should therefore be
    // unreachable now. It stays as a fail-safe rather than being deleted,
    // because the only thing standing between here and the old behaviour is
    // that one attribute — if it is ever dropped again, this is the guidance
    // that keeps a hosted user from a silent dead end. If you are reading this
    // because you saw the panel in the wild, the escape flag is gone or a
    // browser is ignoring it, and that is the bug to chase.
    //
    // The other two cases (served over plain http, or storage genuinely
    // disabled) are unaffected and remain live.
    var opaqueOrigin = window.origin === 'null';
    var plaintext = location.protocol !== 'https:';
    // Plaintext is the HARD blocker: over http the token is never minted or
    // transmitted (SHELL_USER_TOKEN_JS refuses), so re-opening in a normal tab
    // still fails until the connection is https. So when the page is served
    // insecurely that guidance wins even if the tab is ALSO a sandboxed popup.
    // Only a SECURE sandboxed tab is recoverable by re-opening, so that is the
    // one case that gets the "open in a normal tab" copy-URL affordance.
    var reopenCase = opaqueOrigin && !plaintext;
    var panel = document.createElement('div');
    panel.setAttribute('role', 'alert');
    panel.style.cssText =
      'position:fixed;inset:0;display:flex;align-items:center;' +
      'justify-content:center;padding:2rem;box-sizing:border-box;' +
      'font:16px/1.6 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;' +
      'color:#1a1a1a;background:#fff;';
    var inner = document.createElement('div');
    inner.style.cssText = 'max-width:34rem;width:100%;text-align:left;';
    var h = document.createElement('h1');
    h.style.cssText = 'font-size:1.25rem;margin:0 0 0.75rem;';
    var lead = document.createElement('p');
    lead.style.cssText = 'margin:0 0 1rem;';
    if (plaintext) {
      h.textContent = 'Secure connection required';
      lead.textContent =
        'This hosted Freenet node needs an https:// connection to protect ' +
        'your per-user access key, so the app won’t load over plain ' +
        'http. Reconnect using the https:// address.';
    } else if (opaqueOrigin) {
      h.textContent = 'Open this app in a normal tab';
      lead.textContent =
        'This page opened in a new tab or window from inside a Freenet app ' +
        '(for example via "open link in new tab", a middle-click, or a ' +
        'right-click menu). Tabs opened that way run in a restricted mode ' +
        'that can’t reach the access key this hosted node uses to keep ' +
        'your data separate, so the app won’t load here. The address in this ' +
        'tab looks normal, so reloading or retyping it here seems like it ' +
        'should work. It will not: this tab itself is the one stuck in ' +
        'restricted mode. Open a brand-new tab to continue.';
    } else {
      h.textContent = 'Browser storage required';
      lead.textContent =
        'This hosted Freenet node keeps a per-user access key in your ' +
        'browser to keep your data separate, but storage is unavailable ' +
        'here (it can be blocked in private-browsing mode or by browser ' +
        'settings). Enable storage for this site, or use a different ' +
        'browser, then reload.';
    }
    inner.appendChild(h);
    inner.appendChild(lead);
    // For the secure restricted-tab case, re-opening the same address in a
    // normal tab is the fix, so surface the URL with a one-click copy. We
    // deliberately do NOT offer a "retry" button that re-opens the app in a
    // popup: a popup spawned from this (already sandboxed) context would
    // inherit the sandbox again and hit the exact same dead end, so the user
    // must open a fresh top-level tab themselves. (Gated on reopenCase, not
    // opaqueOrigin, so an http+sandboxed page doesn't offer to re-open a URL
    // that still can't mint a token — see the plaintext heading above.)
    if (reopenCase) {
      var howto = document.createElement('p');
      howto.style.cssText = 'margin:0 0 0.5rem;';
      howto.textContent =
        'Open a brand-new browser tab yourself (Ctrl/Cmd+T), then paste this ' +
        'address into it. Reloading or editing the address in this tab will ' +
        'not work:';
      inner.appendChild(howto);
      var row = document.createElement('div');
      row.style.cssText = 'display:flex;gap:0.5rem;flex-wrap:wrap;';
      var field = document.createElement('input');
      field.type = 'text';
      field.readOnly = true;
      field.value = location.href;
      field.style.cssText =
        'flex:1 1 16rem;min-width:0;padding:0.5rem 0.6rem;' +
        'font:13px/1.4 ui-monospace,SFMono-Regular,Menlo,monospace;' +
        'border:1px solid #ccc;border-radius:6px;color:#1a1a1a;background:#fafafa;';
      field.addEventListener('focus', function () {
        field.select();
      });
      field.addEventListener('click', function () {
        field.select();
      });
      var copyBtn = document.createElement('button');
      copyBtn.type = 'button';
      copyBtn.textContent = 'Copy address';
      copyBtn.style.cssText =
        'padding:0.5rem 0.9rem;border:1px solid #2563eb;border-radius:6px;' +
        'background:#2563eb;color:#fff;font:14px system-ui,sans-serif;' +
        'cursor:pointer;';
      var status = document.createElement('span');
      status.setAttribute('role', 'status');
      status.style.cssText = 'align-self:center;font-size:13px;color:#4b5563;';
      copyBtn.addEventListener('click', function () {
        function fallback() {
          field.select();
          status.textContent = 'Press Ctrl/Cmd+C to copy';
        }
        // navigator.clipboard is often unavailable or rejects in a sandboxed
        // (opaque-origin) context, so always keep the select-and-Ctrl+C path.
        if (navigator.clipboard && navigator.clipboard.writeText) {
          navigator.clipboard.writeText(location.href).then(
            function () {
              status.textContent = 'Copied';
            },
            function () {
              fallback();
            },
          );
        } else {
          fallback();
        }
      });
      row.appendChild(field);
      row.appendChild(copyBtn);
      inner.appendChild(row);
      inner.appendChild(status);
    }
    panel.appendChild(inner);
    // Remove the (not-yet-loaded, data-src) iframe and show the message. The
    // iframe was never navigated, so the app never started.
    if (iframe && iframe.parentNode) {
      iframe.parentNode.removeChild(iframe);
    }
    document.body.appendChild(panel);
    document.title = 'Freenet: app not loaded here';
    // Keep listening for iframe messages purely so the WS-open handler can
    // return an 'error' to any app that somehow loaded; but we never navigate
    // the iframe, so in practice nothing runs. Fall through to install the
    // message listener (whose 'open' case refuses while hostedNoToken).
  } else {
    // Build iframe src from data-src, appending any URL hash for deep
    // linking. Using data-src (not src) in the HTML means the iframe
    // doesn't start loading until we navigate it here, so there is exactly
    // one load -- with the hash already in the URL.
    var iframeDataSrc = iframe.getAttribute('data-src');
    // Cache the contract web prefix; used by nav/popstate path validation.
    // Cross-contract navigation updates this when it accepts a new path
    // so it always reflects the currently loaded contract (see navigate
    // handler below).
    var CONTRACT_PREFIX_RE = /^(\/v[12]\/contract\/web\/[^/]+\/)/;
    var contractPrefixMatch = iframeDataSrc.match(CONTRACT_PREFIX_RE);
    var contractPrefix = contractPrefixMatch ? contractPrefixMatch[1] : null;
    var iframeSrc = iframeDataSrc;
    if (location.hash) {
      iframeSrc += location.hash.slice(0, 8192);
    }
    // Not `iframe.src = ...`: when Back or Forward reloads the shell, Chromium
    // and WebKit sometimes count that as a push. The user then has to press
    // Back twice to leave the page, and Forward is gone.
    navigateFrame(iframeSrc);
    // Seed history state so that back-navigating to the initial entry still
    // has an identifiable __freenet_nav__ record. Using replaceState avoids
    // adding a new entry — we just tag the existing one.
    if (contractPrefix) {
      try {
        history.replaceState(
          { __freenet_nav__: true, iframePath: iframeSrc },
          '',
        );
      } catch (e) {}
    }
  } // end of the non-fail-closed iframe-load block

  function sendToIframe(msg) {
    if (!iframe || !iframe.contentWindow) return;
    iframe.contentWindow.postMessage(msg, '*');
  }

  // Load `path` into the app's frame WITHOUT adding a session-history entry.
  // Setting `iframe.src` on a frame that has already loaded is a push
  // navigation of the frame, which adds a joint-history entry of its own
  // with the top-level URL unchanged (#6550). A same-contract hop then made
  // two entries (the shell's pushState plus the frame's own), so Back
  // stepped only the frame back and the address bar kept the later URL; and
  // the popstate restore's own `iframe.src` push cut off the Forward entry.
  // The shell's pushState is the only history the hop should make, so the
  // frame is navigated with `location.replace`, which a parent may call on a
  // cross-origin (sandboxed, opaque-origin) child.
  function navigateFrame(path) {
    var abs = new URL(path, location.href).href;
    iframeUrl = abs;
    try {
      iframe.contentWindow.location.replace(abs);
    } catch (e) {
      // Not expected in any engine we test. This fallback is a push, so it
      // brings back the extra history entry #6550 removed: say so.
      console.warn(
        'freenet shell: location.replace on the app frame failed; ' +
          'falling back to iframe.src, Back may step the frame only',
        e,
      );
      iframe.src = abs;
    }
  }

  // --- Browser notifications proxy ---------------------------------------
  // The app runs in the sandboxed (opaque-origin) iframe and CANNOT use the
  // Notifications API. The shell is same-origin with the node (a real origin)
  // and can. So the app postMessages the shell, which shows the notification.
  //
  // Permission scope: the Notifications permission is per-ORIGIN, and every
  // contract on this gateway shares the shell's origin (they differ only by
  // path). A browser grant is therefore gateway-WIDE. To keep it effectively
  // per-contract we additionally require a stored per-contract consent flag
  // before EVER showing a notification, and we only ask for the browser
  // permission from a real click on the in-shell affordance below. So one
  // contract's grant never lets a different contract on the same gateway
  // notify the user without its own explicit opt-in.
  function contractConsentKey() {
    // Derive the contract key from the trusted, server-routed path
    // (/v[12]/contract/web/<KEY>/...), NEVER from message content — otherwise a
    // contract could claim another contract's consent. Covers both API versions
    // (v1 and v2) so a v2 load isn't stranded. This is a looser, unanchored
    // match than CONTRACT_PREFIX_RE (which is anchored), which is fine because
    // `location.pathname` is server-controlled and can't contain `?`/`#`.
    //
    // In clean-URL mode the address bar carries no prefix (`/about`), so the
    // key comes from the iframe's `data-src`, which the server rendered with
    // the full prefix. `consentKeyFor` stops at `?`, so the `__sandbox=1`
    // query on data-src does not reach the key.
    var path = CLEAN_URLS
      ? (iframe && iframe.getAttribute('data-src')) || ''
      : location.pathname;
    return consentKeyFor(path);
  }

  // clean-urls:BEGIN — pure; extracted verbatim and unit-tested by
  // shell_bridge_clean_urls.test.mjs. Keep it pure (params/locals only).
  function consentKeyFor(path, prefix) {
    var m = path.match(/\/v[12]\/contract\/web\/([^/?#]+)/);
    if (!m) return null;
    // Canonicalise: percent-encoded spellings of one key (`%41` vs `A`) must
    // share one consent / rate / snooze entry. Fall back to the raw segment
    // when it is not valid percent-encoding.
    var seg = m[1];
    try {
      seg = decodeURIComponent(seg);
    } catch (_) {}
    return (prefix || 'freenet_notify:') + seg;
  }

  // What the address bar shows for a same-contract page. Unchanged outside
  // clean-URL mode; inside it, the contract prefix is replaced by `/`
  // (`/v1/contract/web/<id>/about` -> `/about`), which the node routes back
  // to the same page.
  function addressBarPath(path, prefix, cleanUrls) {
    if (!cleanUrls || !prefix || path.indexOf(prefix) !== 0) return path;
    // Collapse leading slashes and backslashes to one `/`: a result starting
    // `//` or `/\` would be read as a protocol-relative URL (another host).
    return '/' + path.slice(prefix.length).replace(/^[/\\]+/, '');
  }

  // Where a cross-contract link navigates. A custom domain serves only its
  // own contract (the node 404s any other), so in clean-URL mode the hop goes
  // to the public origin, where that contract is served under its prefix.
  function crossContractTarget(path, search, hash, cleanUrls, publicOrigin) {
    var rel = path + search + hash;
    return cleanUrls && publicOrigin ? publicOrigin + rel : rel;
  }

  // The path a same-origin link from the app navigates to. In clean-URL mode
  // the app's own pages are at the root of the domain, so a root-relative
  // link inside the app (`<a href="/about">`) names a page of this contract:
  // it gets the contract prefix, exactly as the node rewrites the same
  // request. Two kinds of path are returned unchanged, because the node does
  // not rewrite them on a custom host either:
  //   - contract-web space (`/v{1,2}/contract/web...`), which the caller
  //     handles as a same- or cross-contract hop;
  //   - the node's reserved API paths, which are endpoints, not pages, so the
  //     caller's shape check then refuses them as navigations. KEEP IN SYNC
  //     with `is_reserved_path` in custom_domains.rs (the unit test reads that
  //     list from the Rust source).
  // Outside clean-URL mode the path is returned unchanged.
  function inAppPath(path, prefix, cleanUrls) {
    if (!cleanUrls || !prefix) return path;
    if (/^\/v[12]\/contract\/web(\/|$)/.test(path)) return path;
    if (
      /^\/v[12]\/(contract\/command|version|hosted\/export|hosted\/migrate\/(mint|pull))$/.test(
        path,
      ) ||
      path === '/freenet-notify-sw.js' ||
      path.indexOf('/permission/') === 0
    ) {
      return path;
    }
    // Collapse leading slashes and backslashes, as addressBarPath does.
    return prefix + path.replace(/^[/\\]+/, '');
  }
  // clean-urls:END

  function contractSnoozeKey() {
    var k = contractConsentKey();
    return k ? k + ':snooze' : null;
  }

  function contractHasConsent() {
    var k = contractConsentKey();
    if (!k) return false;
    try {
      if (localStorage.getItem(k) === 'granted') return true;
    } catch (e) {}
    // Fall back to the in-memory record so a private-mode shell (where
    // localStorage throws) still delivers this session's notifications.
    return inMemoryConsent[k] === true;
  }

  // Records consent; returns false only when there's no contract key to gate on
  // (so the caller must not report 'granted'). Always records in memory so the
  // session works even if persistence fails; persistence is best-effort.
  function setContractConsent() {
    var k = contractConsentKey();
    if (!k) return false;
    inMemoryConsent[k] = true;
    try {
      localStorage.setItem(k, 'granted');
    } catch (e) {}
    return true;
  }

  var NOTIFY_SNOOZE_MS = 24 * 60 * 60 * 1000; // 24h "Not now" cooldown

  function isNotifySnoozed() {
    if (notifySnoozedThisSession) return true;
    var k = contractSnoozeKey();
    if (!k) return false;
    try {
      var v = localStorage.getItem(k);
      if (!v) return false;
      var ts = parseInt(v, 10);
      return isFinite(ts) && Date.now() - ts < NOTIFY_SNOOZE_MS;
    } catch (e) {
      return false;
    }
  }

  function setNotifySnoozed() {
    // In-memory flag makes dismissal effective THIS session even against a
    // contract that spams notification_enable_prompt; the persisted timestamp
    // makes "Not now" stick across reloads for NOTIFY_SNOOZE_MS.
    notifySnoozedThisSession = true;
    var k = contractSnoozeKey();
    if (!k) return;
    try {
      localStorage.setItem(k, String(Date.now()));
    } catch (e) {}
  }

  // Contract-scoped persistence for the notification rate limiter's rolling
  // global window, so a full page reload can't reset the flood cap (#4849): a
  // consented contract could otherwise fire the whole GLOBAL_MAX budget, force
  // a reload (e.g. a same-contract v1<->v2 `navigate`, which the shell treats
  // as cross-contract and reloads the top document), and start over with an
  // empty limiter. Keyed by the SAME version-less contract key as consent
  // (`freenet_notify:<key>`), so the window survives that v1<->v2 reload while
  // staying isolated per contract. sessionStorage is the right store: per-tab
  // (each tab is its own notification surface), same-origin so it persists
  // across the shell's in-place navigate, and auto-cleared when the tab closes.
  // Returns null when there's no contract key — the limiter then runs in-memory
  // only, which is harmless because without a contract key there is no consent
  // and so no notification ever fires.
  // notify-rate-store:BEGIN — the sessionStorage adapter for the flood-cap
  // window. Extracted verbatim between these markers by
  // shell_bridge_notifications.test.mjs (with stubbed `sessionStorage` /
  // `contractConsentKey`) so its load/save behavior — the Array.isArray guard,
  // JSON round-trip, non-finite + future-timestamp filtering, and fail-safe
  // try/catch — is actually exercised, not just source-grepped.
  function makeNotifyRateStore() {
    var ckey = contractConsentKey();
    if (!ckey) return null;
    var storeKey = ckey + ':rate';
    return {
      load: function () {
        try {
          var raw = sessionStorage.getItem(storeKey);
          if (!raw) return null;
          var arr = JSON.parse(raw);
          if (!Array.isArray(arr)) return null;
          // Drop non-finite entries, and any timestamp in the FUTURE relative
          // to now: a backward wall-clock correction between loads would
          // otherwise leave future-dated entries that the 60s window filter
          // keeps (its `now - t` goes negative), locking out notifications
          // until the clock catches up. Clamping here bounds that to 60s (#4849).
          var nowMs = Date.now();
          return arr.filter(function (t) {
            return typeof t === 'number' && isFinite(t) && t <= nowMs;
          });
        } catch (e) {
          return null;
        }
      },
      save: function (recent) {
        try {
          sessionStorage.setItem(storeKey, JSON.stringify(recent));
        } catch (e) {}
      },
    };
  }
  // notify-rate-store:END

  // A per-tag throttle (so distinct rooms aren't dropped) plus a rolling global
  // cap (so a consented contract can't flood with unique tags), with a bounded
  // per-tag map so a distinct-tag flood can't grow memory unbounded. `ok(tag,
  // now)` takes the clock as an argument (rather than reading `Date.now()`
  // inside) so the extracted factory is deterministically unit-testable.
  //
  // notify-rate-limiter:BEGIN — self-contained; extracted verbatim between these
  // markers and unit-tested by
  // crates/core/src/server/shell_bridge_notifications.test.mjs. Keep it pure
  // (no reference to anything outside this function) so the extraction works.
  function makeNotifyRateLimiter(store) {
    var TAG_MIN_MS = 3000; // same-tag throttle window
    var GLOBAL_MAX = 20; // max notifications per rolling window
    var GLOBAL_WINDOW_MS = 60000;
    var MAP_CAP = 128; // bound the per-tag map; evict down to MAP_CAP/2
    var tagTimes = Object.create(null);
    // The rolling global window of accepted-notification timestamps. Optionally
    // rehydrated from an injected `store` so a full page RELOAD can't reset the
    // flood cap (#4849). `store` is an optional {load, save} adapter, kept OUT
    // of this factory so the factory stays pure (references only its params and
    // locals) and the Node unit test can extract it verbatim between the
    // markers and drive it — or inject an in-memory store. Any stale entries in
    // a rehydrated window are dropped by the window filter on the first `ok`.
    var recent = [];
    if (store && typeof store.load === 'function') {
      var loaded = store.load();
      if (loaded && loaded.length) recent = loaded;
    }
    return {
      ok: function (tag, now) {
        var last = tagTimes[tag];
        if (last !== undefined && now - last < TAG_MIN_MS) return false;
        recent = recent.filter(function (t) {
          return now - t < GLOBAL_WINDOW_MS;
        });
        if (recent.length >= GLOBAL_MAX) return false;
        tagTimes[tag] = now;
        recent.push(now);
        // Persist the window so a reload rehydrates it (see #4849). Saved only
        // on the accept path: a stale (unfiltered) persisted window is dropped
        // by the filter above on the next load, so this is always conservative.
        if (store && typeof store.save === 'function') store.save(recent);
        var keys = Object.keys(tagTimes);
        if (keys.length > MAP_CAP) {
          keys.sort(function (a, b) {
            return tagTimes[a] - tagTimes[b];
          });
          for (var i = 0; i < keys.length - MAP_CAP / 2; i++) {
            delete tagTimes[keys[i]];
          }
        }
        return true;
      },
      // Re-read the persisted window into `recent`. Used on bfcache restore: a
      // back-forward-cache page keeps its stale in-memory window and never
      // re-runs the constructor, so a Back-restored older contract page could
      // otherwise reset the flood cap (#4849). Conservative — replaces only
      // when the store has a non-empty window, so a transient empty/error load
      // never resets an in-memory window.
      resync: function () {
        if (store && typeof store.load === 'function') {
          var loaded = store.load();
          if (loaded && loaded.length) recent = loaded;
        }
      },
      // Current size of the per-tag map, so the unit test can assert the
      // MAP_CAP eviction actually bounds it (removing the eviction block would
      // let this grow past MAP_CAP and fail the test). Not used in production.
      tagCount: function () {
        return Object.keys(tagTimes).length;
      },
    };
  }
  // notify-rate-limiter:END

  // Fail-CLOSED, storage-independent cap on shell recovery reloads (MAJOR #2).
  // The cap state lives in the `_freload` query param the reload itself sets, as
  // "<windowStartMs>-<count>": location.replace carries the URL across the
  // reload, and the TOP document's URL is NOT writable by the sandboxed contract
  // (it can read its own referrer but cannot set the top location), so the count
  // cannot be reset by a misbehaving iframe. Unlike sessionStorage (which is
  // swallowed in private/no-storage mode, resetting the window every document
  // and failing OPEN), the URL is always present — so the cap holds even with no
  // storage. Returns { allow, url }: allow=false means the cap is hit.
  //
  // reload-url-cap:BEGIN — pure, extracted & unit-tested by
  // shell_bridge_reload.test.mjs. Keep it pure (only params/locals) so the
  // extraction works.
  function reloadUrlCapDecision(href, now) {
    var PARAM = '_freload';
    var MAX = 3; // max recovery reloads per rolling window
    var WINDOW_MS = 60000; // rolling window
    var url;
    try {
      url = new URL(href);
    } catch (e) {
      return { allow: false, url: href };
    }
    var raw = url.searchParams.get(PARAM);
    var windowStart = now;
    var count = 0;
    if (raw) {
      var dash = raw.indexOf('-');
      var ts = parseInt(dash >= 0 ? raw.slice(0, dash) : raw, 10);
      var c = dash >= 0 ? parseInt(raw.slice(dash + 1), 10) : 0;
      // Only continue an existing window when its start is a sane, non-future
      // timestamp still inside the window; otherwise start a fresh window. A
      // malformed value (only reachable by a user hand-editing the URL, never by
      // the contract) just resets to a fresh window — the loop bound still holds
      // because each reload re-reads and re-increments the count it wrote.
      if (isFinite(ts) && ts <= now && now - ts < WINDOW_MS) {
        windowStart = ts;
        count = isFinite(c) && c > 0 ? c : 0;
      }
    }
    if (count >= MAX) return { allow: false, url: url.toString() };
    url.searchParams.set(PARAM, windowStart + '-' + (count + 1));
    return { allow: true, url: url.toString() };
  }

  // The query string `search` (as URL.search gives it) without any `_freload`
  // pair, every other pair kept byte for byte. Re-serialising through
  // URLSearchParams would re-encode the app's own params (`%20` -> `+`, `~` ->
  // `%7E`, a bare `flag` -> `flag=`), and shell_page forwards them to the app
  // unchanged: an app may read them raw or have signed them. Each pair is
  // read behind a '?', since URLSearchParams strips one leading '?': a pair
  // that itself starts with '?' is then read as the whole query reads it.
  function dropFreloadPairs(search) {
    var s = search.charAt(0) === '?' ? search.slice(1) : search;
    if (!s) return '';
    return s
      .split('&')
      .filter(function (p) {
        return new URLSearchParams('?' + p).get('_freload') === null;
      })
      .join('&');
  }

  // Once this shell is served, the app link has answered and `_freload` has
  // done its job — but it stays in the address bar, so a link a person copies
  // from there carries it. Opened later, top-level, on a node still joining,
  // connecting.html reads that old stamp as an expired recovery window and goes
  // straight to the dashboard (on a custom domain, to its "reload this tab"
  // message) instead of retrying the link. So the shell drops
  // it — but only when that cannot change reloadUrlCapDecision's answer: a
  // count of 0 (connecting.html's own stamp, no recovery reload counted) at
  // once; a live window (count >= 1) once it has expired, when the cap ignores
  // it anyway. Returns null when there is nothing to drop, else { url, delay }:
  // the URL without the param, and the ms to wait before dropping it. The
  // delay is at most WINDOW_MS: a stamp further in the future (a hand-made
  // link, or one written before a large backwards clock correction) is
  // re-decided every WINDOW_MS instead, because a setTimeout delay past
  // 2^31-1 ms fires at once and stripFreload would re-arm it without end.
  // WINDOW_MS must equal reloadUrlCapDecision's; shell_bridge_reload.test.mjs
  // asserts it, and sweeps that stripping never loosens the cap.
  function freloadStripDecision(href, now) {
    var PARAM = '_freload';
    var WINDOW_MS = 60000;
    var url;
    try {
      url = new URL(href);
    } catch (e) {
      return null;
    }
    var raw = url.searchParams.get(PARAM);
    if (raw === null) return null;
    var rest = dropFreloadPairs(url.search);
    url.search = rest ? '?' + rest : '';
    var dash = raw.indexOf('-');
    var ts = parseInt(dash >= 0 ? raw.slice(0, dash) : raw, 10);
    var c = dash >= 0 ? parseInt(raw.slice(dash + 1), 10) : 0;
    var delay = 0;
    // A counted window is kept until it has expired. That includes a
    // FUTURE-dated one: the cap resets it today, but once the clock reaches it
    // the cap honours it, so dropping it early would hand out a fresh budget.
    // Anything else (no count, a malformed stamp, an expired window) the cap
    // already treats as fresh: dropped at once.
    if (isFinite(ts) && isFinite(c) && c > 0 && ts + WINDOW_MS > now) {
      delay = Math.min(ts + WINDOW_MS - now, WINDOW_MS);
    }
    return { url: url.toString(), delay: delay };
  }

  // The frame path for a SAME-CONTRACT navigation (the iframe's src, and
  // history.state.iframePath, which Back/Forward restore): the link's path and
  // query with the routing flag __sandbox=1, and without `_freload` — the
  // shell's own top-level recovery stamp, never the app's (a stale one in the
  // frame would make a later framed connecting page give up at once; see
  // shell_page's filter). `hash` is the already-capped fragment.
  function sameContractFramePath(href, hash) {
    var u = new URL(href);
    u.searchParams.set('__sandbox', '1');
    u.searchParams.delete('_freload');
    return u.pathname + u.search + hash;
  }

  // The query the address bar shows for a SAME-CONTRACT navigation: the
  // link's own query without the params the node treats as its own, which
  // must not be reloaded from the address bar: `__sandbox*` and
  // `authToken*` (prefix match, as `is_sensitive_query_param` in
  // client_api.rs) and the shell's recovery stamp `_freload`. Names are
  // compared percent-decoded. Filtered pair by pair, as dropFreloadPairs
  // does, so the app's own pairs keep their exact bytes (`%20`, `~`, a bare
  // `flag`). Returns `''` or a string starting with `?`.
  function addressBarSearch(href) {
    var s = new URL(href).search.slice(1);
    if (!s) return '';
    var kept = s.split('&').filter(function (p) {
      if (!p) return false;
      var name = '';
      new URLSearchParams('?' + p).forEach(function (_v, k) {
        name = k;
      });
      return !(
        name.indexOf('__sandbox') === 0 ||
        name.indexOf('authToken') === 0 ||
        name === '_freload'
      );
    });
    return kept.length ? '?' + kept.join('&') : '';
  }
  // reload-url-cap:END

  // Whether a WebSocket close should trigger recovery: ONLY the node's trusted
  // stale-token code (4401 = AUTH_TOKEN_INVALID_CLOSE_CODE) on a close the shell
  // did NOT initiate itself. `clientClosed` is true for iframe-requested closes
  // (see the close proxy), so a contract cannot forge the trigger by asking the
  // shell to close its own socket with code 4401.
  // close-recovery-decision:BEGIN — pure, unit-tested by shell_bridge_reload.test.mjs.
  function isTrustedStaleTokenClose(code, clientClosed) {
    return code === 4401 && !clientClosed;
  }
  // Clamp any WebSocket application-range (4000-4999) close code the iframe asks
  // the shell to send down to a normal close, so it can never surface 4401 (or
  // any app code) to the onclose handler — a second, independent guard on top of
  // the `clientClosed` mark against a contract forging the recovery trigger.
  function clampProxiedCloseCode(code) {
    if (typeof code === 'number' && code >= 4000 && code <= 4999) return 1000;
    return code;
  }
  // close-recovery-decision:END

  // Drop the recovery stamp from the address bar (see freloadStripDecision).
  // Re-decided from the CURRENT URL when the timer fires, since the shell's
  // hash forwarding may have replaced it meanwhile; history.state is kept.
  function stripFreload() {
    var d = freloadStripDecision(location.href, Date.now());
    if (!d) return;
    if (d.delay > 0) {
      setTimeout(stripFreload, d.delay);
      return;
    }
    try {
      history.replaceState(history.state, '', d.url);
    } catch (e) {
      // An address bar we cannot rewrite keeps the stamp: the old behaviour.
    }
  }
  stripFreload();

  // Re-fetch THIS shell HTML to mint a fresh auth token — the autonomous
  // recovery a manual refresh performs, now driven by the node's trusted 4401
  // close (see AUTH_TOKEN_INVALID_CLOSE_CODE) rather than any iframe request.
  // Bounded fail-closed by reloadUrlCapDecision, and once-per-document by
  // recoveryReloadTriggered. location.replace (not assign) leaves no dead
  // history entry.
  function triggerRecoveryReload() {
    if (recoveryReloadTriggered) return;
    var decision = reloadUrlCapDecision(location.href, Date.now());
    if (!decision.allow) return;
    recoveryReloadTriggered = true;
    try {
      location.replace(decision.url);
    } catch (e) {
      location.reload();
    }
  }

  function notifyStatusToIframe(status) {
    sendToIframe({
      __freenet_shell__: true,
      type: 'notification_status',
      status: status,
    });
  }

  // Show a small, clearly host-owned affordance and, on a REAL click in this
  // shell frame, request the browser permission. The prompt must be triggered
  // by a gesture in the shell: a click inside the sandboxed iframe does not
  // reliably grant the shell the transient activation the browser requires for
  // Notification.requestPermission().
  // notify-offer:BEGIN (extracted verbatim by shell_bridge_notifications.test.mjs)
  // Like showAppNotification, every `notification_enable_prompt` gets exactly
  // one status reply — including the already-showing case, which would
  // otherwise answer with silence a client can't tell from a lost message.
  function maybeOfferNotifications() {
    if (typeof Notification === 'undefined') {
      notifyStatusToIframe('unsupported');
      return;
    }
    if (Notification.permission === 'denied') {
      notifyStatusToIframe('denied');
      return;
    }
    if (Notification.permission === 'granted' && contractHasConsent()) {
      // Returning user who already opted in: pre-warm the notification service
      // worker now so it's active before the first message arrives (mobile
      // needs it to show anything; racing its activation would drop the first).
      ensureNotifyServiceWorker();
      notifyStatusToIframe('granted');
      return;
    }
    // Respect a prior "Not now": makes dismissal effective against a contract
    // that re-sends notification_enable_prompt, and persists for a cooldown.
    if (isNotifySnoozed()) {
      notifyStatusToIframe('dismissed');
      return;
    }
    if (notifyAffordanceShown) {
      // The bar is already on screen awaiting a click: the prompt is pending,
      // not lost. Reply so a client can tell "still deciding" from "dropped".
      notifyStatusToIframe('default');
      return;
    }
    notifyAffordanceShown = true;

    var bar = document.createElement('div');
    bar.setAttribute('role', 'dialog');
    bar.setAttribute('aria-label', 'Enable notifications');
    bar.style.cssText =
      'position:fixed;left:50%;bottom:16px;transform:translateX(-50%);' +
      'z-index:2147483647;display:flex;align-items:center;gap:12px;' +
      'max-width:calc(100% - 32px);padding:10px 14px;border-radius:10px;' +
      'background:#1b1f24;color:#fff;font:14px/1.3 system-ui,sans-serif;' +
      'box-shadow:0 4px 20px rgba(0,0,0,0.35);';
    var label = document.createElement('span');
    label.textContent = 'Get notified of new messages?';
    label.style.cssText = 'flex:1;';
    var enable = document.createElement('button');
    enable.textContent = 'Enable';
    enable.style.cssText =
      'cursor:pointer;border:none;border-radius:6px;padding:6px 12px;' +
      'background:#2e65a0;color:#fff;font:inherit;font-weight:600;';
    var dismiss = document.createElement('button');
    dismiss.textContent = 'Not now';
    dismiss.style.cssText =
      'cursor:pointer;border:none;border-radius:6px;padding:6px 10px;' +
      'background:transparent;color:#9aa4b2;font:inherit;';

    function close() {
      notifyAffordanceShown = false;
      try {
        document.body.removeChild(bar);
      } catch (e) {}
    }
    enable.addEventListener('click', function () {
      var called = false;
      var done = function (perm) {
        if (called) return; // some browsers fire BOTH the callback and promise
        called = true;
        if (perm === 'granted' && setContractConsent()) {
          // Pre-warm the notification service worker the instant the user opts
          // in, so it's active by the time the first message arrives (mobile
          // needs it to show anything at all).
          ensureNotifyServiceWorker();
          notifyStatusToIframe('granted');
        } else if (perm === 'granted') {
          // Granted but no contract key to gate on — nothing would deliver.
          notifyStatusToIframe('undeliverable');
        } else {
          notifyStatusToIframe(perm === 'denied' ? 'denied' : 'default');
        }
        close();
      };
      try {
        // requestPermission is promise-based on modern browsers and
        // callback-based on older ones — support both. Resolve `done` on
        // rejection too, so a failed prompt never strands the affordance.
        var p = Notification.requestPermission(done);
        if (p && typeof p.then === 'function') {
          p.then(done, function () {
            done('default');
          });
        }
      } catch (e) {
        done('default');
      }
    });
    dismiss.addEventListener('click', function () {
      setNotifySnoozed();
      notifyStatusToIframe('dismissed');
      close();
    });
    bar.appendChild(label);
    bar.appendChild(enable);
    bar.appendChild(dismiss);
    document.body.appendChild(bar);
  }
  // notify-offer:END

  // --- Service-worker fallback for notifications (mobile) ----------------
  // Desktop browsers show notifications with the page-level `new
  // Notification(...)` constructor (used unchanged in showAppNotification).
  // Mobile browsers (Chrome / Firefox on Android) REFUSE that constructor — it
  // throws, and the ONLY supported way to show a notification there is
  // ServiceWorkerRegistration.showNotification(). So we register a tiny
  // same-origin service worker (served at NOTIFY_SW_URL) and use it ONLY as the
  // fallback when the constructor throws. Desktop behavior is therefore
  // unchanged; the worker path exists solely to make mobile work.
  //
  // The worker also routes a notification click back to this shell: the click
  // fires in the worker (not the page), so the worker posts it to the shell,
  // which forwards it to the iframe as the same `notification_click` the
  // page-level onclick path emits. Registration is lazy — only users who have
  // enabled notifications register the worker (pre-warmed on opt-in in
  // maybeOfferNotifications). On DESKTOP the constructor succeeds first, so the
  // worker is never used to display: desktop's notification DISPLAY and CLICK
  // path are unchanged, and only a dormant same-origin worker is registered so
  // mobile has it ready.
  var NOTIFY_SW_URL = '/freenet-notify-sw.js';
  var notifySwPromise = null;
  var notifySwMsgListenerAdded = false;

  // Reading the serviceWorker property off navigator THROWS a SecurityError in
  // a sandboxed document without 'allow-same-origin' — the property EXISTS on
  // Navigator
  // (so an `in`-operator feature-check passes) but its getter
  // throws. A feature-check must therefore attempt the read itself. The shell
  // top page is not sandboxed today, but this bridge must never assume that:
  // in 0.2.107 an unguarded read here threw during the eager
  // installNotifyClickListener() call and killed freenetBridge before its
  // message handlers installed, breaking every locally-served web app (#4945).
  function serviceWorkerOrNull() {
    try {
      return typeof navigator !== 'undefined'
        ? navigator.serviceWorker || null
        : null;
    } catch (e) {
      return null;
    }
  }

  // Forward a worker-posted notification click to the iframe. Installed at most
  // once, and EAGERLY at shell startup (see the call below) — NOT only on lazy
  // SW registration: a persistent notification can outlive a shell reload, and
  // if it's clicked before the reloaded app triggers notification setup, the
  // worker posts the click to this (matching) client and we must already be
  // listening or the click is lost. Listening is harmless when no worker is
  // registered, so it doesn't require a secure context.
  function installNotifyClickListener() {
    if (notifySwMsgListenerAdded) return;
    var sw = serviceWorkerOrNull();
    if (!sw) {
      return;
    }
    notifySwMsgListenerAdded = true;
    sw.addEventListener('message', function (event) {
      var d = event && event.data;
      if (!d || d.__freenet_notify_click__ !== true) return;
      try {
        window.focus();
      } catch (e) {}
      sendToIframe({
        __freenet_shell__: true,
        type: 'notification_click',
        tag: typeof d.tag === 'string' ? d.tag : null,
      });
    });
  }

  function ensureNotifyServiceWorker() {
    if (notifySwPromise) return notifySwPromise;
    if (!serviceWorkerOrNull() || !window.isSecureContext) {
      // No SW support, or an insecure (plain-http, non-localhost) origin where
      // registration would fail. This is permanent for the page, so cache it —
      // the page-level constructor path covers these (desktop) cases.
      notifySwPromise = Promise.resolve(null);
      return notifySwPromise;
    }
    installNotifyClickListener();
    try {
      notifySwPromise = navigator.serviceWorker.register(NOTIFY_SW_URL).then(
        function (reg) {
          return reg;
        },
        function () {
          // Don't cache a TRANSIENT failure (e.g. the script fetch failing
          // during a node restart) for the whole page lifetime — clear the memo
          // so a later notification retries registration.
          notifySwPromise = null;
          return null;
        },
      );
    } catch (e) {
      // A synchronous throw from register() is unusual; allow a retry too.
      notifySwPromise = null;
      return Promise.resolve(null);
    }
    return notifySwPromise;
  }

  // Resolve to a ServiceWorkerRegistration able to showNotification(), or null
  // if unavailable within `timeoutMs`. Bounded so a slow/never-activating worker
  // never stalls a notification — the caller reports it undeliverable instead.
  function notifyRegistrationReady(timeoutMs) {
    var swContainer = serviceWorkerOrNull();
    if (!swContainer) {
      return Promise.resolve(null);
    }
    return ensureNotifyServiceWorker().then(function (reg) {
      if (!reg) return null;
      if (reg.active) return reg;
      // Registered but not yet active (first visit): wait briefly for it.
      return new Promise(function (resolve) {
        var settled = false;
        var t = setTimeout(function () {
          if (!settled) {
            settled = true;
            resolve(null);
          }
        }, timeoutMs);
        swContainer.ready.then(
          function (ready) {
            if (!settled) {
              settled = true;
              clearTimeout(t);
              resolve(ready || null);
            }
          },
          function () {
            if (!settled) {
              settled = true;
              clearTimeout(t);
              resolve(null);
            }
          },
        );
      });
    });
  }

  // notify-show:BEGIN (extracted verbatim by shell_bridge_notifications.test.mjs)
  // Every well-formed `notification` message gets exactly one status reply:
  // EVERY path out of this function posts one, whether it displayed or dropped.
  // The display paths re-affirm 'granted', and that re-affirmation is what
  // retracts an earlier 'undeliverable' — e.g. the first notification of a
  // session racing the service worker's activation — which otherwise stuck for
  // the whole session (#5043). Two bounds on the guarantee: a `notification`
  // whose `title` isn't a string never reaches here (the dispatcher's type
  // check drops it), and delivery of the status itself is best-effort, since
  // sendToIframe no-ops when the iframe is gone.
  function showAppNotification(msg) {
    if (typeof Notification === 'undefined') {
      notifyStatusToIframe('unsupported');
      return;
    }
    // Gate on BOTH the browser permission and this contract's own consent.
    // A framed app can't read Notification.permission itself (opaque origin),
    // so a permission revoked in site settings after a 'granted' is only
    // visible to it if we report it here.
    if (Notification.permission !== 'granted') {
      notifyStatusToIframe(
        Notification.permission === 'denied' ? 'denied' : 'default',
      );
      return;
    }
    if (!contractConsentKey()) {
      // No contract key to gate consent on: permanent for this page, and
      // re-prompting can never fix it. maybeOfferNotifications reports the same
      // condition as 'undeliverable'; keep the two in agreement rather than
      // sending the app into a prompt loop it cannot win.
      notifyStatusToIframe('undeliverable');
      return;
    }
    if (!contractHasConsent()) {
      // Browser-granted but this contract isn't opted in. Reported as 'default'
      // — the same client-visible meaning as a browser 'default': not enabled
      // yet, and the next notification_enable_prompt can still fix it.
      notifyStatusToIframe('default');
      return;
    }
    // Notification renders text only (no markup), so no HTML-injection risk;
    // still cap length to prevent oversized/abusive content.
    var title = String(msg.title).slice(0, 128);
    var opts = {};
    if (typeof msg.body === 'string') opts.body = msg.body.slice(0, 256);
    // Coalesce per contract (+ optional app tag) so a busy room replaces rather
    // than stacks notifications; scope the tag to the contract so contracts
    // can't collide.
    var ckey = contractConsentKey() || 'freenet_notify:app';
    opts.tag =
      ckey + ':' + (typeof msg.tag === 'string' ? msg.tag.slice(0, 64) : 'msg');
    // Per-tag throttle + rolling global cap: distinct rooms aren't dropped, but
    // a consented contract can't flood with unique tags.
    if (!notifyLimiter.ok(opts.tag, Date.now())) {
      // Coalesced by the shell's own flood policy, NOT a delivery problem:
      // permission and consent are both intact. Report 'granted' so the app
      // can't confuse a throttled message with a lost one — and so a throttled
      // message still retracts a stale 'undeliverable'. Reporting
      // 'undeliverable' here would be the #5043 bug in reverse: a working,
      // deliberately-throttled setup made to look broken.
      notifyStatusToIframe('granted');
      return;
    }
    // Cap the routing tag like opts.tag — it's attacker-controlled (the app
    // supplies msg.tag) and is echoed back into the iframe on click.
    var routeTag = typeof msg.tag === 'string' ? msg.tag.slice(0, 64) : null;
    // Carry the room tag AND this shell's own URL so the worker's
    // notificationclick routes the click back to THIS contract's shell (and
    // reopens it if closed) — never another contract's tab. fnUrl is the shell's
    // own same-origin location; the framed app can influence its subpath/hash
    // (via the navigate proxy) but NOT the leading /v[12]/contract/web/<key>/
    // segment, which is the only part the worker routes on. On a custom domain
    // the URL has no such segment, so fnCleanUrls tells the worker that this
    // origin serves only this contract. Harmless on the page-level path (which
    // routes via n.onclick).
    // Cap fnUrl length too (2048, matching the clipboard cap). Deliberately a
    // different cap than the 8192 hash limit; a 1024-char cap is avoided here
    // because the hash-limit guard test forbids that exact literal file-wide.
    opts.data = {
      fnTag: routeTag,
      fnUrl: location.href.slice(0, 2048),
      fnCleanUrls: CLEAN_URLS,
    };

    // Desktop: use the page-level constructor, UNCHANGED. Mobile: it throws
    // (unsupported), so we fall through to the service-worker path below — the
    // only way to show a notification on mobile.
    var shownByConstructor = false;
    try {
      var n = new Notification(title, opts);
      // Set the instant the constructor returns: it has ALREADY displayed, so a
      // throw from anything below (an exotic onclick setter) must not fall
      // through to the worker path and display the same notification twice.
      shownByConstructor = true;
      n.onclick = function () {
        try {
          window.focus();
        } catch (e) {}
        // Tell the app which notification was clicked so it can route to the room.
        sendToIframe({
          __freenet_shell__: true,
          type: 'notification_click',
          tag: routeTag,
        });
        try {
          n.close();
        } catch (e) {}
      };
    } catch (e) {
      // EXPECTED on mobile Chrome/Firefox: the non-persistent `new
      // Notification()` constructor is unsupported and throws, so we deliver via
      // the service worker below. Logged because on DESKTOP this same throw
      // means a real bug (malformed opts, permission lost between the check and
      // the call) and is otherwise indistinguishable from the mobile path.
      try {
        console.debug('freenet: Notification constructor threw', e);
      } catch (e2) {}
    }
    // Report OUTSIDE the try: the try must contain only the display attempt, so
    // its catch means "constructor unsupported" and nothing else. A throw from
    // the status post inside it would look like a constructor failure and fall
    // through to a second, duplicate delivery.
    if (shownByConstructor) {
      notifyStatusToIframe('granted');
      return;
    }

    // Post at most once from the async chain: the .catch below is a backstop for
    // the whole chain, INCLUDING a throw from a status post in the success
    // branch, which would otherwise turn one reply into two.
    var swReplied = false;
    function swReply(status) {
      if (swReplied) return;
      swReplied = true;
      notifyStatusToIframe(status);
    }

    notifyRegistrationReady(1500)
      .then(function (reg) {
        if (reg && typeof reg.showNotification === 'function') {
          // Return the inner promise so a rejection (or a synchronous throw, or
          // a non-thenable return) lands in the single .catch below.
          return reg.showNotification(title, opts).then(function () {
            // Delivered: re-affirm, retracting any earlier 'undeliverable'.
            swReply('granted');
          });
        }
        // No usable service worker (e.g. an insecure-context http origin) AND
        // the page-level constructor threw: nothing can display it. Tell the app
        // so it need not keep sending; the in-app unread badge is the fallback.
        swReply('undeliverable');
      })
      .catch(function () {
        // Anything else the worker path can throw or reject with — a
        // SecurityError from a sandboxed service-worker property read (the
        // #4945 getter hazard, see serviceWorkerOrNull), a showNotification
        // that throws or returns a non-promise. Nothing was
        // displayed, so the app must hear about it rather than wait forever.
        swReply('undeliverable');
      });
  }
  // notify-show:END

  // Install the click-forward listener eagerly on every shell load (see
  // installNotifyClickListener) so a click on a persistent notification that
  // outlived a reload is still delivered even before the reloaded app triggers
  // notification setup. Cheap and inert when no worker ever posts.
  installNotifyClickListener();

  // --- Geolocation proxy -------------------------------------------------
  // The app frame cannot use navigator.geolocation (opaque origin; see
  // geolocation_shim.js, injected into every app page). The shim forwards
  // getCurrentPosition / watchPosition / clearWatch here. The shell is on the
  // node's real origin, so it can call the real API, but only after THIS
  // contract has the user's consent, asked in a bar the shell draws (outside
  // the app's frame, so the app cannot draw or click it).
  //
  // Scope: as with notifications, the browser's own geolocation grant is per
  // ORIGIN and every app on this node shares the shell's origin. The shell's
  // per-contract consent is what keeps one app's grant from serving another.
  // The contract key comes from the server-routed path (contractConsentKey),
  // never from a message.
  //
  // geo-broker:BEGIN (extracted verbatim and driven with fakes by
  // shell_bridge_geolocation.test.mjs). Keep it free of globals: everything
  // it touches comes in through `deps`.
  //
  // deps: {
  //   geolocation: the real navigator.geolocation, or null,
  //   storage: { get(key), set(key, value) } (may throw),
  //   consentKey: 'freenet_geo:<contract>' or null (no contract: always deny),
  //   denyKey: 'freenet_geo_deny:<contract>' (when the user last chose Deny),
  //   now: function () returning the time in ms,
  //   hosted: true on a hosted node ("Always" is not offered there: hosted
  //     nodes have no page to revoke it from),
  //   prompt: function (offerAlways, decide) shows the consent bar, calls
  //     decide('once' | 'always' | 'deny') at most once, and returns a
  //     function that removes the bar unanswered,
  //   post: function (msg) sends msg to the app frame,
  //   setTimer / clearTimer: setTimeout / clearTimeout (injected for tests),
  // }
  //
  // "once" lasts for this shell page (the tab, until it is reloaded or leaves
  // the app), like a browser's "Allow this time"; the bar says so.
  //
  // Limit: consent belongs to the contract in the shell's URL, not to the
  // document in the frame. A document the frame was navigated to without the
  // shell (an app's own script, or a form in content the app renders) is
  // served under the shell's contract, and that includes a page on any other
  // website (the sandbox lets the frame navigate itself). That needs the
  // app's own page to do it, as with notification consent and the WebSocket
  // bridge.
  function makeGeoBroker(deps) {
    var MAX_WATCHES = 8;
    // Equal to MAX_QUEUED, so every request held behind the bar can start
    // when the user allows.
    var MAX_GETS_IN_FLIGHT = 16;
    var MAX_QUEUED = 16;
    var MAX_TIMEOUT_MS = 10 * 60 * 1000;
    var DOC_RE = /^[0-9a-zA-Z]{8,64}$/;
    // A Deny is kept this long, so an app that forces a reload (or the user
    // pressing F5) does not bring the bar straight back. Locally it is the
    // notification bar's "Not now" span, and /permission/apps can clear it.
    // A hosted node or custom domain has no page to clear it from, so a
    // mistaken Deny there lasts an hour.
    var DENY_MS = deps.hosted ? 60 * 60 * 1000 : 24 * 60 * 60 * 1000;

    var currentDoc = null;
    // 'once' | 'deny' | null, for the life of this shell page. A Deny is
    // remembered here so an app that keeps asking gets PERMISSION_DENIED
    // without a new bar each time.
    var session = null;
    // Set when the user chose "Always" but storage would not keep it (private
    // window, storage disabled): honoured for this page only.
    var alwaysThisPage = false;
    var promptOpen = false;
    // Removes the bar unanswered (returned by deps.prompt).
    var closePrompt = null;
    // Bars taken away before the user answered (the page went away, by the
    // app or by the user navigating, or the request was cleared). One up
    // for at least WITHDRAW_MIN_MS (the length of the arming wait, a proxy
    // for having been clickable) counts towards MAX_WITHDRAWN; every one
    // counts towards
    // MAX_QUICK_WITHDRAWN, a looser limit that tolerates a component
    // mounting twice or a request cleared at once, but stops a bar being
    // shown and pulled away forever before it can be answered either way.
    // Past either limit, further requests on this page fail with
    // POSITION_UNAVAILABLE without a bar. This is not a Deny: nothing is
    // stored. It ends on a reload, on another tab's Always or cleared Deny,
    // or WITHDRAW_FORGET_MS after the last withdrawal; the counts are also
    // forgotten after that long without one, and reset by any answer given
    // before the limit is reached.
    var withdrawn = 0;
    var quickWithdrawn = 0;
    var lastWithdrawnAt = 0;
    var throttled = false;
    var MAX_WITHDRAWN = 3;
    var MAX_QUICK_WITHDRAWN = 8;
    var WITHDRAW_MIN_MS = 600;
    var WITHDRAW_FORGET_MS = 10 * 60 * 1000;
    function unthrottle() {
      throttled = false;
      withdrawn = 0;
      quickWithdrawn = 0;
    }
    var promptShownAt = 0;
    var queue = [];
    var watches = new Map(); // id -> realId (ids are per currentDoc)
    // One-off requests of the current document still waiting on the real
    // API. A replaced document's requests keep running until they settle or
    // reach the deadline, so they are counted apart (getsTotal) under a
    // larger cap, and do not hold the new document's slots.
    var getsInFlight = 0;
    var getsGen = 0;
    var getsTotal = 0;
    var MAX_GETS_TOTAL = 4 * MAX_GETS_IN_FLIGHT;

    function storedAlways() {
      if (deps.hosted || !deps.consentKey) return false;
      try {
        return deps.storage.get(deps.consentKey) === 'granted';
      } catch (e) {
        return false;
      }
    }

    function storedDeny() {
      if (!deps.denyKey) return false;
      try {
        var ts = parseInt(deps.storage.get(deps.denyKey), 10);
        return isFinite(ts) && Math.abs(deps.now() - ts) < DENY_MS;
      } catch (e) {
        return false;
      }
    }

    // 'allow' | 'deny' | 'throttled' | 'ask'. An answer given in this tab
    // comes first: a Deny given in another tab does not take back this tab's
    // "Allow while this tab is open", which is what that button promises.
    function decision() {
      if (!deps.consentKey) return 'deny';
      if (session === 'deny') return 'deny';
      if (session === 'once' || alwaysThisPage) return 'allow';
      if (storedDeny()) return 'deny';
      if (storedAlways()) return 'allow';
      if (
        throttled &&
        Math.abs(deps.now() - lastWithdrawnAt) >= WITHDRAW_FORGET_MS
      ) {
        unthrottle();
      }
      if (throttled) return 'throttled';
      return 'ask';
    }

    function sendError(doc, id, code, message, final) {
      deps.post({
        __freenet_geo__: true,
        doc: doc,
        id: id,
        kind: 'error',
        final: final === true,
        error: { code: code, message: message },
      });
    }

    function plainPosition(p) {
      var c = (p && p.coords) || {};
      function num(v) {
        return typeof v === 'number' && isFinite(v) ? v : null;
      }
      return {
        timestamp: num(p && p.timestamp),
        coords: {
          latitude: num(c.latitude),
          longitude: num(c.longitude),
          accuracy: num(c.accuracy),
          altitude: num(c.altitude),
          altitudeAccuracy: num(c.altitudeAccuracy),
          heading: num(c.heading),
          speed: num(c.speed),
        },
      };
    }

    function cleanOptions(o) {
      var out = {};
      if (!o || typeof o !== 'object') return out;
      if (o.enableHighAccuracy === true) out.enableHighAccuracy = true;
      if (typeof o.timeout === 'number' && o.timeout >= 0) {
        out.timeout = Math.min(o.timeout, MAX_TIMEOUT_MS);
      }
      if (typeof o.maximumAge === 'number' && o.maximumAge >= 0) {
        out.maximumAge = o.maximumAge;
      }
      return out;
    }

    function stopWatch(id) {
      var realId = watches.get(id);
      if (realId === undefined) return;
      watches.delete(id);
      try {
        deps.geolocation.clearWatch(realId);
      } catch (e) {}
    }

    function stopAll() {
      Array.from(watches.keys()).forEach(stopWatch);
    }

    // A position or error from the real API is delivered only if the
    // requesting document is still the one in the frame and consent still
    // holds; otherwise it is dropped (and a watch stopped).
    function live(doc) {
      return doc === currentDoc && decision() === 'allow';
    }

    function start(req) {
      var doc = req.doc;
      var id = req.id;
      if (!deps.geolocation) {
        sendError(doc, id, 2, 'Location is not available.', true);
        return;
      }
      if (req.type === 'get') {
        if (getsInFlight >= MAX_GETS_IN_FLIGHT || getsTotal >= MAX_GETS_TOTAL) {
          sendError(doc, id, 2, 'Too many location requests.', true);
          return;
        }
        getsInFlight++;
        getsTotal++;
        var gen = getsGen;
        var settled = false;
        var timer = null;
        var settle = function () {
          if (settled) return false;
          settled = true;
          getsTotal--;
          if (gen === getsGen) getsInFlight--;
          if (timer !== null) deps.clearTimer(timer);
          return true;
        };
        // The real API may never call back (a dismissed browser prompt, no
        // location provider, no timeout given). The shell's own deadline
        // frees the slot and tells the app, so a stuck request cannot use
        // up the cap for the rest of the page. It is the cap, not the app's
        // timeout: the real API applies that itself, and per the spec does
        // not count the time the browser's own prompt is open, which a
        // shell timer started here would.
        var deadline = MAX_TIMEOUT_MS;
        timer = deps.setTimer(function () {
          timer = null;
          if (!settle() || doc !== currentDoc) return;
          sendError(doc, id, 3, 'Timeout expired', true);
        }, deadline + 1000);
        try {
          deps.geolocation.getCurrentPosition(
            function (p) {
              if (!settle() || doc !== currentDoc) return;
              if (decision() !== 'allow') {
                sendError(doc, id, 1, 'Location access was revoked.', true);
                return;
              }
              deps.post({
                __freenet_geo__: true,
                doc: doc,
                id: id,
                kind: 'position',
                position: plainPosition(p),
              });
            },
            function (err) {
              if (!settle() || doc !== currentDoc) return;
              sendError(doc, id, (err && err.code) || 2, '', true);
            },
            req.options,
          );
        } catch (e) {
          if (settle()) sendError(doc, id, 2, '', true);
        }
        return;
      }
      // watch
      if (watches.has(id)) return;
      if (watches.size >= MAX_WATCHES) {
        sendError(doc, id, 2, 'Too many location watches.', true);
        return;
      }
      var realId;
      try {
        realId = deps.geolocation.watchPosition(
          function (p) {
            if (!live(doc)) {
              if (doc === currentDoc) {
                stopWatch(id);
                sendError(doc, id, 1, 'Location access was revoked.', true);
              }
              return;
            }
            if (!watches.has(id)) return;
            deps.post({
              __freenet_geo__: true,
              doc: doc,
              id: id,
              kind: 'position',
              position: plainPosition(p),
            });
          },
          function (err) {
            if (doc !== currentDoc || !watches.has(id)) return;
            var code = (err && err.code) || 2;
            // Like the real API, a watch survives TIMEOUT / UNAVAILABLE and
            // ends on PERMISSION_DENIED.
            if (code === 1) stopWatch(id);
            sendError(doc, id, code, '', code === 1);
          },
          req.options,
        );
      } catch (e) {
        sendError(doc, id, 2, '', true);
        return;
      }
      watches.set(id, realId);
    }

    function deny(req) {
      sendError(req.doc, req.id, 1, 'User denied Geolocation', true);
    }

    function refuseThrottled(req) {
      sendError(
        req.doc,
        req.id,
        2,
        'Location requests were withdrawn too often; reload, or wait ten minutes, to ask again.',
        true,
      );
    }

    // remember: false when the Deny was already stored by another tab.
    function decide(choice, remember) {
      if (!promptOpen) return;
      promptOpen = false;
      closePrompt = null;
      unthrottle();
      if ((choice === 'once' || choice === 'always') && deps.denyKey) {
        // A Deny recorded by another tab of this app gives way to this
        // answer; otherwise it would override it.
        try {
          if (deps.storage.get(deps.denyKey))
            deps.storage.set(deps.denyKey, '');
        } catch (e) {}
      }
      if (choice === 'always' && !deps.hosted && deps.consentKey) {
        var kept = false;
        try {
          deps.storage.set(deps.consentKey, 'granted');
          kept = deps.storage.get(deps.consentKey) === 'granted';
        } catch (e) {}
        if (!kept) alwaysThisPage = true;
      } else if (choice === 'once' || choice === 'always') {
        session = 'once';
      } else {
        session = 'deny';
        try {
          if (deps.denyKey && remember !== false) {
            deps.storage.set(deps.denyKey, String(deps.now()));
          }
          // A Deny also ends an Always given earlier (in another tab), so the
          // grant does not come back when the Deny expires.
          if (!deps.hosted && deps.consentKey && storedAlways()) {
            deps.storage.set(deps.consentKey, '');
          }
        } catch (e) {}
      }
      var pending = queue;
      queue = [];
      pending.forEach(function (req) {
        if (req.doc !== currentDoc) return;
        if (decision() === 'allow') start(req);
        else deny(req);
      });
    }

    // The document that asked is gone, so nothing is waiting on the bar:
    // remove it rather than let a later click grant for nobody.
    function dropQueue() {
      queue = [];
      if (promptOpen) {
        promptOpen = false;
        var t = deps.now();
        if (Math.abs(t - lastWithdrawnAt) >= WITHDRAW_FORGET_MS) unthrottle();
        lastWithdrawnAt = t;
        quickWithdrawn++;
        if (t - promptShownAt >= WITHDRAW_MIN_MS) withdrawn++;
        if (
          withdrawn >= MAX_WITHDRAWN ||
          quickWithdrawn >= MAX_QUICK_WITHDRAWN
        ) {
          throttled = true;
        }
        var close = closePrompt;
        closePrompt = null;
        if (close) close();
      }
    }

    function adoptDoc(doc) {
      if (doc === currentDoc) return;
      // Only one document is in the frame at a time, so a new one saying
      // hello means the previous one is gone: end everything it started.
      stopAll();
      dropQueue();
      currentDoc = doc;
      getsGen++;
      getsInFlight = 0;
    }

    // The shell's own per-app decision. The browser's permission for the
    // node origin is separate: if the user blocked it there, this can say
    // 'granted' and requests still fail with PERMISSION_DENIED.
    function permissionState() {
      var d = decision();
      return d === 'allow' ? 'granted' : d === 'deny' ? 'denied' : 'prompt';
    }

    function onMessage(msg) {
      if (!msg || typeof msg.doc !== 'string' || !DOC_RE.test(msg.doc)) {
        return;
      }
      var doc = msg.doc;
      var type = msg.type;
      if (type === 'hello') {
        adoptDoc(doc);
        return;
      }
      if (type === 'bye') {
        if (doc === currentDoc) {
          stopAll();
          dropQueue();
          currentDoc = null;
          getsGen++;
          getsInFlight = 0;
        }
        return;
      }
      var id = msg.id;
      if (typeof id !== 'number' || !(id >= 1 && id <= 1e9) || id % 1 !== 0) {
        return;
      }
      if (type === 'clear') {
        if (doc !== currentDoc) return;
        stopWatch(id);
        queue = queue.filter(function (r) {
          return r.id !== id;
        });
        // Nothing left waiting on the bar: remove it, so a later click does
        // not grant for an app that no longer asks.
        if (!queue.length) dropQueue();
        return;
      }
      if (type === 'perm') {
        // navigator.permissions.query({name: 'geolocation'}) in the frame.
        // Answered for any document of this frame, so the app's promise
        // always settles; the answer is this app's own state.
        deps.post({
          __freenet_geo__: true,
          doc: doc,
          id: id,
          kind: 'perm',
          state: deps.geolocation ? permissionState() : 'denied',
        });
        return;
      }
      // Only the document that said hello last may act. A late message from
      // a replaced document must not take the frame back from its successor.
      if (doc !== currentDoc) return;
      if (type !== 'get' && type !== 'watch') return;
      if (!deps.geolocation) {
        // No real API (e.g. an insecure http origin): say so without asking.
        sendError(doc, id, 2, 'Location is not available.', true);
        return;
      }
      var req = {
        type: type,
        doc: doc,
        id: id,
        options: cleanOptions(msg.options),
      };
      var d = decision();
      if (d === 'allow') {
        start(req);
      } else if (d === 'deny') {
        deny(req);
      } else if (d === 'throttled') {
        refuseThrottled(req);
      } else {
        if (queue.length >= MAX_QUEUED) {
          sendError(doc, id, 2, 'Too many location requests.', true);
          return;
        }
        queue.push(req);
        if (!promptOpen) {
          promptOpen = true;
          promptShownAt = deps.now();
          closePrompt = deps.prompt(!deps.hosted, decide) || null;
        }
      }
    }

    // Consent changed in another tab (the /permission/apps page revoking it,
    // or site data being cleared). Re-check, and stop everything if this page
    // no longer has consent. An "Allow once" on this page is revoked too:
    // revoking means stop now.
    function onStorage(key) {
      if (key !== null && key === deps.denyKey) {
        if (storedDeny()) {
          // Deny chosen in another tab: answer this tab's open bar the same.
          if (promptOpen) {
            var closeBar = closePrompt;
            if (closeBar) closeBar();
            decide('deny', false);
          }
        } else {
          // A Deny cleared on /permission/apps (or by an Allow in another
          // tab, the user's newer answer for this app) lets this page ask
          // again too.
          if (session === 'deny') session = null;
          unthrottle();
        }
        return;
      }
      if (key === null && session === 'deny' && !storedDeny()) session = null;
      if (key !== null && key !== deps.consentKey) return;
      if (storedAlways()) {
        unthrottle();
        // Always chosen in another tab: answer this tab's open bar the same.
        if (promptOpen) {
          var close = closePrompt;
          if (close) close();
          decide('always');
        }
        return;
      }
      // An Always removed because another tab chose Deny leaves this tab's
      // own answer in place; one revoked on /permission/apps (or by
      // clearing site data) ends it: revoking means stop now.
      if (!storedDeny()) {
        alwaysThisPage = false;
        if (session === 'once') session = null;
      }
      if (decision() !== 'allow') {
        Array.from(watches.keys()).forEach(function (id) {
          stopWatch(id);
          if (currentDoc) {
            sendError(currentDoc, id, 1, 'Location access was revoked.', true);
          }
        });
      }
    }

    return {
      onMessage: onMessage,
      onStorage: onStorage,
      watchCount: function () {
        return watches.size;
      },
    };
  }
  // geo-broker:END

  // Shell side of the consent bar for makeGeoBroker. Drawn in the shell's own
  // document, above the app frame, styled like the notifications bar. The
  // buttons ignore clicks for GEO_PROMPT_ARM_MS after the bar appears, so an
  // app cannot get a user to click Allow by having them click quickly where
  // the bar is about to appear.
  var GEO_PROMPT_ARM_MS = 600;
  function showGeoPrompt(offerAlways, decide) {
    var bar = document.createElement('div');
    bar.setAttribute('role', 'dialog');
    bar.setAttribute('aria-label', 'Location request');
    bar.style.cssText =
      'position:fixed;left:50%;bottom:16px;transform:translateX(-50%);' +
      // One below the notification bar and the delegate permission
      // overlay (both 2147483647): the overlay must stay on top.
      'z-index:2147483646;display:flex;align-items:center;gap:12px;' +
      'flex-wrap:wrap;max-width:calc(100% - 32px);padding:10px 14px;' +
      'border-radius:10px;background:#1b1f24;color:#fff;' +
      'font:14px/1.3 system-ui,sans-serif;' +
      'box-shadow:0 4px 20px rgba(0,0,0,0.35);';
    var text = document.createElement('div');
    text.style.cssText = 'flex:1;min-width:200px;';
    var line = document.createElement('div');
    line.textContent = 'This app wants to know your location.';
    var who = document.createElement('div');
    who.style.cssText =
      'font:12px/1.3 monospace;color:#9aa4b2;word-break:break-all;';
    var key = geoConsentKey();
    var appId = key ? key.slice(GEO_KEY_PREFIX.length) : '?';
    who.textContent =
      'Freenet app ' +
      (appId.length > 20 ? appId.slice(0, 8) + '...' + appId.slice(-8) : appId);
    // The title is set by the app, so it is shown as its claim, in its own
    // isolated span with its own colour and no quote marks around it, so
    // there is no quote for a lookalike character (modifier letters
    // included) to close. Letters with their marks, digits, spaces, plain
    // punctuation and the joiners some scripts need (ZWNJ, ZWJ) are kept;
    // Hangul fillers, which draw nothing, are not. Runs of combining marks
    // and joiners together are cut to two, so a joiner cannot split a pile
    // of marks into runs that each pass. A title with no letter or digit
    // left (only emoji, say) shows no claim. The span is one line, clipped
    // across but not up and down, so a very wide title cannot push the
    // shell's own text off the screen and the marks above and below a
    // letter are still drawn.
    var title = Array.from(
      (document.title || '')
        .normalize('NFC')
        .replace(/(?!\u200C|\u200D)[^\p{L}\p{M}\p{N} .,:;!?&()'+#@/_-]/gu, '')
        .replace(/[\u115F\u1160\u3164\uFFA0]/gu, '')
        .replace(/((?:\p{M}|\u200C|\u200D){2})(?:\p{M}|\u200C|\u200D)+/gu, '$1')
        .replace(/^(?:\p{M}|\u200C|\u200D)+/u, ''),
    )
      .slice(0, 64)
      .join('')
      .replace(/(?:\u200C|\u200D)+$/u, '');
    if (/[\p{L}\p{N}]/u.test(title) && title !== 'Freenet') {
      who.appendChild(document.createTextNode(' - calls itself '));
      var claim = document.createElement('span');
      claim.setAttribute('data-geo-title', '');
      claim.style.cssText =
        'unicode-bidi:isolate;font-style:italic;color:#e6edf3;' +
        'background:#2d333b;border-radius:3px;padding:0 4px;' +
        'display:inline-block;max-width:100%;box-sizing:border-box;' +
        'vertical-align:bottom;white-space:nowrap;word-break:normal;' +
        'text-overflow:ellipsis;overflow:hidden;' +
        'overflow-x:clip;overflow-y:visible;';
      claim.setAttribute('dir', 'auto');
      claim.textContent = title;
      who.appendChild(claim);
    }
    // Says why a click did not count (the buttons are dimmed until armed;
    // a mouse click also needs the pointer to have moved onto the button).
    var hint = document.createElement('div');
    hint.setAttribute('data-geo-hint', '');
    hint.setAttribute('aria-live', 'polite');
    // Shown above the bar so that it never changes the bar's layout: a
    // button moving out from under the pointer would refuse the next click.
    hint.style.cssText =
      'position:absolute;left:0;right:0;bottom:calc(100% + 6px);' +
      'font-size:12px;color:#f0c674;text-align:center;pointer-events:none;';
    text.appendChild(line);
    text.appendChild(who);
    text.appendChild(hint);
    bar.appendChild(text);

    // Event timestamps (ev.timeStamp) and performance.now() share a clock.
    // The wait starts only once the bar has been painted (two animation
    // frames after it is added), and each press is judged by when the input
    // happened, not when its handler ran. Otherwise an app on the shell's
    // thread (Firefox and Safari run same-site frames there) could block the
    // thread past the wait, and clicks queued meanwhile would land on a bar
    // the user never saw.
    function clock() {
      return performance.now();
    }
    var armedAt = Infinity;
    var done = false;
    // Re-arm whenever something else may have covered or uncovered the bar:
    // another shell overlay (the notification bar sits in the same place;
    // the delegate permission overlay is shown and hidden by style) added,
    // removed, shown or hidden; the tab coming back into view; the window
    // regaining focus (an app's popup placed over the bar). And a press or
    // key on the bar before it is armed, or a held key repeating, starts the
    // wait again, so a stream of taps never reaches an armed button.
    // Otherwise the click that dismisses whatever covered the bar could be
    // followed by one on an already-armed button.
    // data-armed mirrors whether a click would count now (tests wait on it
    // instead of guessing how long painting takes); the buttons are dimmed
    // until then, so an ignored click is visible.
    var armTimer = null;
    var buttons = [];
    function showArmed(on) {
      // A "wait" hint is out of date once the bar arms.
      if (on && hint.textContent.indexOf('Wait') === 0) hint.textContent = '';
      if (on) bar.setAttribute('data-armed', '1');
      else bar.removeAttribute('data-armed');
      buttons.forEach(function (b) {
        b.style.opacity = on ? '1' : '0.5';
      });
    }
    function setArmedAt(t) {
      armedAt = t;
      // Whatever re-armed the bar may have covered it: a mouse press needs
      // fresh movement inside the bar again, away from where the pointer
      // was when it re-armed.
      hoverAt = lastAt;
      hoverMoved = false;
      hoverSince = Infinity;
      showArmed(false);
      if (armTimer !== null) clearTimeout(armTimer);
      armTimer = null;
      if (t === Infinity) return;
      armTimer = setTimeout(
        function () {
          armTimer = null;
          if (!done && armedAt === t) showArmed(true);
        },
        Math.max(0, t - clock()) + 1,
      );
    }
    function rearm() {
      if (armedAt === Infinity) return; // not painted yet; armed after paint
      setArmedAt(clock() + GEO_PROMPT_ARM_MS);
    }
    function armAfterPaint() {
      setArmedAt(Infinity);
      requestAnimationFrame(function () {
        requestAnimationFrame(function () {
          if (!done) setArmedAt(clock() + GEO_PROMPT_ARM_MS);
        });
      });
    }
    // Fullscreen puts the app frame in the top layer, above the bar: no click
    // counts while anything is fullscreen, and leaving fullscreen re-arms.
    function onFullscreen() {
      rearm();
    }
    // Only a fixed-position element (a shell overlay) can cover this one.
    function isOverlay(n) {
      if (!n || n.nodeType !== 1 || n === bar || bar.contains(n)) return false;
      try {
        return getComputedStyle(n).position === 'fixed';
      } catch (e) {
        return n.style && n.style.position === 'fixed';
      }
    }
    // Fixed elements present now or added later, so that removing one is
    // noticed even when it was fixed by a stylesheet (a detached node has
    // no computed style).
    var fixedSeen = new Set();
    Array.prototype.forEach.call(document.body.children, function (n) {
      if (isOverlay(n)) fixedSeen.add(n);
    });
    var observer = null;
    try {
      observer = new MutationObserver(function (records) {
        for (var i = 0; i < records.length; i++) {
          var r = records[i];
          var nodes = Array.prototype.slice
            .call(r.addedNodes)
            .concat(Array.prototype.slice.call(r.removedNodes));
          // A removed node has no computed style; judge it by its own.
          var removedFixed = Array.prototype.some.call(
            r.removedNodes,
            function (n) {
              return (
                n.nodeType === 1 &&
                n !== bar &&
                (fixedSeen.has(n) || (n.style && n.style.position === 'fixed'))
              );
            },
          );
          Array.prototype.forEach.call(r.addedNodes, function (n) {
            if (isOverlay(n)) fixedSeen.add(n);
          });
          // An element that is fixed now, or was (it may have stopped
          // covering the bar).
          var changed =
            r.type === 'attributes' &&
            (isOverlay(r.target) || fixedSeen.has(r.target));
          if (r.type === 'attributes' && isOverlay(r.target)) {
            fixedSeen.add(r.target);
          }
          if (removedFixed || nodes.some(isOverlay) || changed) {
            rearm();
            return;
          }
        }
      });
      observer.observe(document.body, {
        childList: true,
        subtree: true,
        attributes: true,
        attributeFilter: ['style', 'class', 'hidden'],
      });
    } catch (e) {}
    document.addEventListener('visibilitychange', rearm);
    // The page or the visual viewport changing size moves things relative
    // to the bar (a soft keyboard closing, for one).
    window.addEventListener('resize', rearm);
    if (window.visualViewport) {
      window.visualViewport.addEventListener('resize', rearm);
    }
    // Focus leaving this browser window (an app's popup over the bar) and
    // coming back re-arms. The app usually asks from a click in its own
    // frame, so focus is in the frame and the shell window gets no blur or
    // focus event for it; document.hasFocus() is true while any frame of
    // this window has focus, so it is polled while the bar is up, and
    // checked again on every press. Focus moving between the shell and the
    // app frame does not change it, so the user's click on the bar counts.
    var hadFocus = document.hasFocus();
    function checkFocus() {
      var f = document.hasFocus();
      if (f && !hadFocus) rearm();
      hadFocus = f;
    }
    var focusTimer = setInterval(checkFocus, 100);
    window.addEventListener('focus', checkFocus);
    document.addEventListener('fullscreenchange', onFullscreen);
    document.addEventListener('webkitfullscreenchange', onFullscreen);
    bar.addEventListener(
      'pointerdown',
      function (ev) {
        checkFocus();
        if (pressTime(ev) < armedAt) rearm();
      },
      true,
    );
    bar.addEventListener(
      'keydown',
      function (ev) {
        checkFocus();
        if (ev.repeat || pressTime(ev) < armedAt) rearm();
      },
      true,
    );
    // Focus arriving on a button re-arms it, so a quick "Tab, Tab, Enter"
    // (which an app can talk a user through) does not grant: the user has
    // to pause on the button. A mouse press never focuses a button (its
    // mousedown is cancelled below), so this does not cost a mouse click.
    bar.addEventListener('focusin', function () {
      rearm();
    });
    // A mouse press counts only if the pointer moved inside the bar since
    // it was last armed, at least HOVER_MIN_MS before the press. Something
    // that covered the bar and closes under a still pointer (an app's popup,
    // or a dropdown or picker from the app frame, none of which the shell
    // can see) leaves the pointer over a button without it having moved
    // there, and a quick second click would otherwise count. Touch and pen
    // have no hover, so they are not held to this.
    var HOVER_MIN_MS = 250;
    var hoverAt = null;
    var lastAt = null;
    var hoverMoved = false;
    var hoverSince = Infinity;
    function onEnter(ev) {
      hoverAt = lastAt = ev.clientX + ',' + ev.clientY;
      hoverMoved = false;
      hoverSince = Infinity;
    }
    // The dwell counts from the first movement, not from the pointer
    // entering: a covering picker that closes may make the browser report
    // the pointer as entering the bar where it already was.
    function onMove(ev) {
      var at = ev.clientX + ',' + ev.clientY;
      lastAt = at;
      if (hoverAt === null) hoverAt = at;
      else if (at !== hoverAt && !hoverMoved) {
        hoverMoved = true;
        hoverSince = pressTime(ev);
      }
    }
    function onLeave() {
      hoverAt = lastAt = null;
      hoverMoved = false;
      hoverSince = Infinity;
    }
    bar.addEventListener('pointerenter', onEnter);
    bar.addEventListener('pointermove', onMove);
    bar.addEventListener('pointerleave', onLeave);
    function pressTime(ev) {
      var t = ev && typeof ev.timeStamp === 'number' ? ev.timeStamp : 0;
      // Some engines once used epoch milliseconds for timeStamp; fall back
      // to the handler time there.
      return t > 0 && t < 1e12 ? t : clock();
    }
    function fullscreen() {
      return !!(document.fullscreenElement || document.webkitFullscreenElement);
    }
    function close() {
      done = true;
      if (armTimer !== null) clearTimeout(armTimer);
      if (observer) observer.disconnect();
      document.removeEventListener('visibilitychange', rearm);
      window.removeEventListener('resize', rearm);
      if (window.visualViewport) {
        window.visualViewport.removeEventListener('resize', rearm);
      }
      clearInterval(focusTimer);
      window.removeEventListener('focus', checkFocus);
      document.removeEventListener('fullscreenchange', onFullscreen);
      document.removeEventListener('webkitfullscreenchange', onFullscreen);
      try {
        document.body.removeChild(bar);
      } catch (e) {}
    }
    function button(label, choice, primary) {
      var b = document.createElement('button');
      b.textContent = label;
      b.setAttribute('data-geo-choice', choice);
      b.style.cssText =
        'cursor:pointer;border:none;border-radius:6px;padding:6px 12px;' +
        'font:inherit;' +
        (primary
          ? 'background:#2e65a0;color:#fff;font-weight:600;'
          : 'background:transparent;color:#9aa4b2;');
      // A click counts only if the press that made it (pointerdown, or the
      // Enter / Space keydown for a keyboard activation, detail 0) started
      // after the bar was armed, so a press already in progress when the bar
      // appears or is uncovered cannot land on a button.
      // A click with no key behind it and no pointer (a screen reader's
      // or voice control's activate action) needs only the bar to be armed;
      // the app cannot send events into the shell.
      var pressedAt = -Infinity;
      var pressMoved = false;
      var keyAt = null;
      var pressDwelt = true;
      b.addEventListener('pointerdown', function (ev) {
        var t = pressTime(ev);
        pressedAt = t;
        pressMoved = ev.pointerType !== 'mouse' || hoverMoved;
        pressDwelt =
          ev.pointerType !== 'mouse' || t - hoverSince >= HOVER_MIN_MS;
      });
      // A mouse press never moves focus into the bar. Otherwise a click
      // the bar refuses (a still pointer, a double click as it appears)
      // would leave a button focused, and a following Space or Enter would
      // be judged only by the key rule and grant. Keyboard users reach the
      // bar by Tab, which re-arms it (the focusin handler above).
      b.addEventListener('mousedown', function (ev) {
        ev.preventDefault();
      });
      b.addEventListener('keydown', function (ev) {
        if (ev.key === 'Enter' || ev.key === ' ') {
          keyAt = ev.repeat ? -Infinity : pressTime(ev);
          // A pointer press that never became a click (dragged off,
          // cancelled) must not make this key's click count as a pointer's.
          pressedAt = -Infinity;
        }
      });
      b.addEventListener('click', function (ev) {
        checkFocus();
        var key = keyAt;
        var pressed = pressedAt;
        keyAt = null;
        pressedAt = -Infinity;
        if (done) return;
        var ok = !fullscreen() && pressTime(ev) >= armedAt;
        var why = 'Wait a moment, then try again.';
        // A click that followed a pointer press is judged as one, whatever
        // its detail says.
        if (ok && ((ev && ev.detail > 0) || pressed !== -Infinity)) {
          ok = pressed >= armedAt && pressMoved && pressDwelt;
          if (pressed >= armedAt && !pressMoved) {
            why = 'Move the pointer onto the button, then click.';
          } else if (pressed >= armedAt && !pressDwelt) {
            why = 'Hold the pointer on the button a moment, then click.';
          }
        } else if (ok && key !== null) {
          ok = key >= armedAt;
        }
        if (!ok) {
          hint.textContent = why;
          return;
        }
        close();
        decide(choice);
      });
      b.style.opacity = '0.5';
      buttons.push(b);
      return b;
    }
    // Deny comes first in the DOM, so a Tab out of the app lands on it; the
    // flex order keeps it last on screen.
    var deny = button('Deny', 'deny', false);
    deny.style.order = '3';
    bar.appendChild(deny);
    var once = button('Allow while this tab is open', 'once', true);
    once.style.order = '1';
    bar.appendChild(once);
    if (offerAlways) {
      var always = button('Always allow this app', 'always', false);
      always.style.order = '2';
      bar.appendChild(always);
    }
    document.body.appendChild(bar);
    armAfterPaint();
    return close;
  }

  // Version-less per-contract key, from the same trusted path as the
  // notification consent key (contractConsentKey) but under its own prefix.
  // apps_permissions.html lists and revokes keys with this prefix: keep the
  // two in step.
  var GEO_KEY_PREFIX = 'freenet_geo:';
  var GEO_DENY_PREFIX = 'freenet_geo_deny:';
  function geoConsentKey() {
    var path = CLEAN_URLS
      ? (iframe && iframe.getAttribute('data-src')) || ''
      : location.pathname;
    return consentKeyFor(path, GEO_KEY_PREFIX);
  }

  var geoBroker = makeGeoBroker({
    // Without a secure context the real API exists but always fails, so the
    // broker answers POSITION_UNAVAILABLE without showing the bar.
    geolocation:
      window.isSecureContext && navigator.geolocation
        ? navigator.geolocation
        : null,
    storage: {
      get: function (k) {
        return localStorage.getItem(k);
      },
      set: function (k, v) {
        localStorage.setItem(k, v);
      },
    },
    consentKey: geoConsentKey(),
    denyKey: (function () {
      var k = geoConsentKey();
      return k ? GEO_DENY_PREFIX + k.slice(GEO_KEY_PREFIX.length) : null;
    })(),
    now: function () {
      return Date.now();
    },
    // A custom domain (clean-URL mode) is treated like a hosted node: its
    // grants would live in that domain's storage, which the node's
    // /permission/apps page cannot see or revoke.
    hosted: hostedMode === true || CLEAN_URLS,
    prompt: showGeoPrompt,
    post: sendToIframe,
    setTimer: function (fn, ms) {
      return setTimeout(fn, ms);
    },
    clearTimer: function (t) {
      clearTimeout(t);
    },
  });
  window.addEventListener('storage', function (e) {
    geoBroker.onStorage(e.key);
  });

  window.addEventListener('message', function (event) {
    if (event.source !== iframe.contentWindow) return;
    var msg = event.data;
    if (!msg) return;

    // Geolocation requests from geolocation_shim.js (see makeGeoBroker).
    if (msg.__freenet_geo__ === true) {
      geoBroker.onMessage(msg);
      return;
    }

    // Handle shell-level messages (title, favicon) from iframe
    if (msg.__freenet_shell__) {
      if (msg.type === 'title' && typeof msg.title === 'string') {
        // Truncate to prevent UI spoofing with excessively long titles
        document.title = msg.title.slice(0, 128);
      } else if (msg.type === 'favicon' && typeof msg.href === 'string') {
        // Only allow https: and data: schemes to prevent exfiltration
        try {
          var scheme = msg.href.split(':')[0].toLowerCase();
          if (scheme !== 'https' && scheme !== 'data') return;
        } catch (e) {
          return;
        }
        var link = document.querySelector('link[rel="icon"]');
        if (link) link.href = msg.href;
      } else if (msg.type === 'hash' && typeof msg.hash === 'string') {
        // Only allow # fragments — reject anything that could modify path/query.
        // Note: replaceState (not pushState) is intentional — avoids polluting
        // browser history with every in-app route change. This also means
        // replaceState does NOT fire popstate or hashchange, preventing loops.
        var h = msg.hash.slice(0, 8192);
        if (h.length > 0 && h.charAt(0) === '#') {
          // Preserve the existing state object (which may carry our
          // __freenet_nav__ marker) so popstate can still restore the iframe.
          // If the current entry is tagged, also update its iframePath to
          // include the new fragment — otherwise back/forward would restore
          // the iframe without the user's current fragment position.
          var curState = history.state;
          if (
            curState &&
            curState.__freenet_nav__ === true &&
            typeof curState.iframePath === 'string'
          ) {
            var basePath = curState.iframePath.split('#')[0];
            // Keep iframeUrl in step: the frame is already on this fragment,
            // so a later popstate onto this entry must not reload it.
            if (
              iframeUrl &&
              iframeUrl.split('#')[0] === new URL(basePath, location.href).href
            ) {
              iframeUrl = new URL(basePath + h, location.href).href;
            }
            history.replaceState(
              { __freenet_nav__: true, iframePath: basePath + h },
              '',
              h,
            );
          } else {
            history.replaceState(history.state, '', h);
          }
        }
      } else if (msg.type === 'clipboard' && typeof msg.text === 'string') {
        // Sandboxed iframes can't use navigator.clipboard due to permissions
        // policy. Proxy clipboard writes through the trusted shell instead.
        // Write-only — no readText proxy to prevent exfiltration.
        // Rate-limited to 1 write/sec to prevent clipboard spam from
        // malicious contracts. Requires transient user activation (browser
        // enforced) — works when the iframe sends this in a click handler.
        var now = Date.now();
        if (now - lastClipboard >= 1000) {
          lastClipboard = now;
          try {
            navigator.clipboard.writeText(msg.text.slice(0, 2048));
          } catch (e) {}
        }
        // NOTE: there is deliberately no iframe-initiated `type:'reload'` handler.
        // Peer-restart recovery is driven autonomously by the node's trusted 4401
        // close code (see triggerRecoveryReload / the ws.onclose handler), NOT by
        // the sandboxed app asking — a request the app could otherwise abuse to
        // force top-level reloads / token minting. river#400's reload message is
        // an intentional no-op on new nodes (the two are decoupled).
      } else if (
        msg.type === 'download' &&
        typeof msg.filename === 'string' &&
        typeof msg.base64 === 'string'
      ) {
        // Download proxy: contracts inside the sandboxed (null-origin)
        // iframe can't reliably trigger file downloads — `<a download>`
        // either silently fails (Firefox) or saves to an inaccessible
        // location (Chrome). The shell runs in the real origin and
        // can do it normally.
        //
        // Validation:
        //  - filename: stripped of path separators and leading dots,
        //    capped at 128 chars, no nulls
        //  - mimeType: only a small allowlist (data URLs from arbitrary
        //    types could be exploited by malicious contracts)
        //  - base64: capped at ~10 MiB raw bytes
        //  - rate-limit: 1 download per 2s, same reasoning as clipboard
        var now2 = Date.now();
        if (now2 - lastDownload < 2000) {
          console.warn('[freenet] download rate-limited (>1 per 2s)');
          return;
        }
        // Charge the rate-limit budget for *every* attempt (even rejected
        // ones) so a malicious iframe can't burn host CPU by spamming
        // invalid payloads at high frequency.
        lastDownload = now2;
        var rawName = msg.filename;
        if (rawName.indexOf('\0') !== -1) {
          console.warn('[freenet] download rejected: null byte in filename');
          return;
        }
        // Strip path components — keep only the basename. Normalise
        // both `/` and `\` so a malicious contract can't smuggle in a
        // backslash on POSIX.
        var slash = rawName.lastIndexOf('/');
        if (slash >= 0) rawName = rawName.slice(slash + 1);
        var bslash = rawName.lastIndexOf('\\');
        if (bslash >= 0) rawName = rawName.slice(bslash + 1);
        // Strip leading dots so a contract can't write a dotfile.
        while (rawName.charAt(0) === '.') rawName = rawName.slice(1);
        rawName = rawName.slice(0, 128);
        if (rawName.length === 0) {
          console.warn(
            '[freenet] download rejected: empty filename after sanitisation',
          );
          return;
        }
        var mime =
          typeof msg.mimeType === 'string'
            ? msg.mimeType
            : 'application/octet-stream';
        var ALLOWED_MIME = {
          'application/json': 1,
          'application/octet-stream': 1,
          'text/plain': 1,
          'text/csv': 1,
        };
        // Disallowed MIMEs are downgraded to octet-stream rather than
        // rejected, so callers always get *some* download — but log it
        // so the contract author can fix the mismatch.
        if (!ALLOWED_MIME[mime]) {
          console.warn(
            '[freenet] download MIME ' +
              mime +
              ' downgraded to application/octet-stream',
          );
          mime = 'application/octet-stream';
        }
        // base64 max length ≈ 4/3 * raw size; 10 MiB raw → ~13.4 MiB b64.
        // Round up to 14 MiB for a small safety margin.
        if (msg.base64.length > 14 * 1024 * 1024) {
          console.warn(
            '[freenet] download rejected: payload exceeds 14 MiB base64 cap',
          );
          return;
        }
        var raw;
        try {
          raw = atob(msg.base64);
        } catch (e) {
          console.warn('[freenet] download rejected: base64 decode failed');
          return;
        }
        var len = raw.length;
        var bytes = new Uint8Array(len);
        for (var i = 0; i < len; i++) bytes[i] = raw.charCodeAt(i) & 0xff;
        var blob;
        try {
          blob = new Blob([bytes], { type: mime });
        } catch (e) {
          console.warn('[freenet] download rejected: Blob construction failed');
          return;
        }
        var url;
        try {
          url = URL.createObjectURL(blob);
        } catch (e) {
          console.warn('[freenet] download rejected: createObjectURL failed');
          return;
        }
        var a = document.createElement('a');
        a.href = url;
        a.download = rawName;
        a.style.display = 'none';
        document.body.appendChild(a);
        try {
          a.click();
        } catch (e) {}
        document.body.removeChild(a);
        // Defer revoke so the browser has time to start the download.
        setTimeout(function () {
          try {
            URL.revokeObjectURL(url);
          } catch (e) {}
        }, 60000);
      } else if (msg.type === 'notification_enable_prompt') {
        // The app (opaque origin) can't use the Notifications API itself, so it
        // asks the shell to offer notifications. We show an in-shell affordance
        // and fire the actual permission prompt from a real click in THIS frame
        // (see maybeOfferNotifications for why the gesture must be here).
        maybeOfferNotifications();
      } else if (msg.type === 'notification' && typeof msg.title === 'string') {
        // The app asks the shell to display a browser notification. Gated on
        // the browser permission AND this contract's own stored consent, and
        // rate-limited + length-capped (content is attacker-controlled message
        // text). See showAppNotification.
        showAppNotification(msg);
      } else if (msg.type === 'navigate' && typeof msg.href === 'string') {
        // Navigation from the sandboxed iframe. The iframe cannot navigate
        // the top window itself, so it postMessages the shell, which does
        // one of two things:
        //
        //   1. SAME-CONTRACT hop (subpage inside the current contract's
        //      webapp): navigate the frame in place. This preserves the
        //      running shell, auth token, and in-memory state — matching
        //      what a multi-page webapp expects for client-side routing.
        //
        //   2. CROSS-CONTRACT hop (link to a different Freenet contract):
        //      fall through to a top-level window.location.assign. The
        //      gateway serves a fresh shell via `contract_home` for the
        //      new contract, which generates a new auth token and origin
        //      attribution. Reusing the current iframe for a different
        //      contract would keep the old auth token bound to the
        //      original contract, so the server would misattribute every
        //      subsequent delegate/API request (see PR review: Codex P1).
        //
        // This is the fix for the "Delta cannot link to other Freenet
        // contracts without forcing a new tab" report: cross-contract
        // links now navigate in place via a full shell reload, instead of
        // being silently dropped.
        //
        // Security posture:
        // - Same-origin only (rejects cross-site). The sandbox still
        //   blocks contract JS from reading gateway cookies or same-origin
        //   state.
        // - Target path must match the contract-webapp shape
        //   /v[12]/contract/web/{key}/... . This rejects /v1/node/...,
        //   /v1/delegate/..., or any other gateway endpoint as a
        //   navigation target.
        // - Sandbox iframe attributes are NOT widened. The shell remains
        //   the sole code with top-level navigation authority.
        // - Cross-contract navigation via window.location.assign is the
        //   same privilege level as a user middle-clicking a link today
        //   (target="_blank" + allow-popups already escapes the sandbox
        //   and can reach any Freenet contract). The difference is that
        //   the destination now loads in the same tab instead of a new
        //   one.
        //
        // Cap href length to prevent a malicious contract from bloating
        // history.state or the address bar with arbitrarily large URLs.
        if (msg.href.length > 4096) return;
        try {
          var resolved = new URL(msg.href, iframeUrl || iframe.src);
          // Same-origin only.
          if (resolved.origin !== location.origin) return;
          // In clean-URL mode, a root-relative in-app link (`/about`) is a
          // page of this contract; see inAppPath. Elsewhere a no-op.
          var cleanPath = inAppPath(
            resolved.pathname,
            contractPrefix,
            CLEAN_URLS,
          );
          if (cleanPath !== resolved.pathname) resolved.pathname = cleanPath;
          // Contract-webapp shape check. This is the security boundary
          // that prevents the handler from being used to navigate to
          // gateway internals (/v1/node/..., /v1/delegate/...) or to
          // non-contract paths in general. The contract-key segment is
          // validated server-side in the freshly-loaded shell path via
          // ContractInstanceId::from_bytes, so we only need a loose
          // shape check here — a bogus key still produces a 4xx from the
          // gateway, not a silent bypass.
          var newPrefixMatch = cleanPath.match(CONTRACT_PREFIX_RE);
          if (!newPrefixMatch) return;
          var newContractPrefix = newPrefixMatch[1];
          // Cap the hash component to match the 8192-byte cap used by
          // the hash-forwarding path; the iframe path is stored in
          // history.state so unbounded hashes would bloat the per-tab
          // history record.
          var cappedHash = resolved.hash ? resolved.hash.slice(0, 8192) : '';

          if (newContractPrefix === contractPrefix) {
            // SAME-CONTRACT: navigate the frame in place. This preserves
            // the running shell, auth token, and client-side state.
            //
            // Close any open WebSocket connections from the previous
            // page to prevent resource leaks. The old iframe document
            // will be destroyed when src changes, orphaning any
            // connection callbacks.
            connections.forEach(function (ws) {
              try {
                ws.close();
              } catch (e) {}
            });
            connections.clear();
            // Build new sandbox URL preserving __sandbox=1, without the
            // recovery stamp (see sameContractFramePath).
            var newIframePath = sameContractFramePath(
              resolved.href,
              cappedHash,
            );
            navigateFrame(newIframePath);
            // Push a history entry so back/forward navigate between
            // visited subpages, and update the address bar to the
            // non-sandbox URL. The sandbox flag is intentionally omitted
            // from the outer URL; the shell always re-adds it when
            // loading the iframe. See issue #3839. The link's query is
            // kept (minus the node's routing params) so a reload of the
            // address bar serves the same page (#6550).
            try {
              history.pushState(
                { __freenet_nav__: true, iframePath: newIframePath },
                '',
                addressBarPath(cleanPath, contractPrefix, CLEAN_URLS) +
                  addressBarSearch(resolved.href) +
                  cappedHash,
              );
            } catch (e) {}
          } else {
            // CROSS-CONTRACT: top-level navigation. The gateway's
            // contract_home handler re-runs and generates a fresh auth
            // token + origin attribution for the destination contract.
            // The browser's normal back/forward history takes care of
            // cross-contract restoration — no popstate handling needed.
            //
            // Include `resolved.search` so any query parameters the link
            // carries (e.g. app-level routing args) survive the hop. The
            // destination shell page strips the sensitive routing params
            // (`__sandbox`, `authToken`) before forwarding the rest into
            // the iframe's `location.search`. The gateway's subpage
            // handler redirects non-root HTML loads to the shell route
            // (see `web_subpages` `Sec-Fetch-Dest` handling), which
            // preserves the filtered query string all the way through,
            // so `/v1/contract/web/{key}/page2?invite=…` still lands on
            // a shell that issues an auth token and forwards `invite`
            // into the iframe.
            try {
              window.location.assign(
                crossContractTarget(
                  cleanPath,
                  resolved.search,
                  cappedHash,
                  CLEAN_URLS,
                  PUBLIC_ORIGIN,
                ),
              );
            } catch (e) {}
          }
        } catch (e) {}
      } else if (msg.type === 'open_url' && typeof msg.url === 'string') {
        // Open a URL in a new tab.
        //
        // Nothing the node injects posts this any more. PR #3818 removed the
        // popup sandbox-escape flag from the app iframe and introduced this
        // bridge in its place, because a popup the sandboxed iframe opened
        // itself inherited the opaque origin — breaking CORS on target sites,
        // and on a hosted node losing the per-user key. #5100 put the flag
        // back (a natively-opened popup is now a real top-level document at
        // this origin, which is the only shape that works in every browser),
        // so both the anchor interceptor and the `window.open` override that
        // used to forward here are gone.
        //
        // The handler stays because it is still REACHABLE, and that is the
        // whole point of the gate below: any contract can postMessage
        // `open_url` directly. Deleting it would be fine only if nothing could
        // send it, which is not the case.
        //
        // Security model: this scheme allow-list is the PRIMARY gate, not
        // defence in depth. A malicious contract iframe can postMessage
        // `open_url` directly without going through the upstream
        // navigation interceptor, so the URL parser + scheme check below
        // is what blocks `javascript:` / `data:` / `file:` etc.
        //
        // Both http and https are accepted because user-pasted markdown
        // links commonly target self-hosted services with no TLS
        // configured. freenet/river#231 was exactly that: the network
        // telemetry dashboard was plain HTTP at the time (it has since
        // moved to HTTPS), and an https-only filter silently swallowed
        // every click on it. Auth tokens never travel through this path
        // — the only operation is `window.open(url, '_blank',
        // 'noopener,noreferrer')` — so HTTP doesn't expose credentials.
        // See freenet/river#231.
        //
        // Do NOT name the dashboard's host here: this file is inlined
        // verbatim into the shell page, and
        // `shell_page_contains_iframe_and_bridge` greps the rendered page
        // for the project's public domain and fails on ANY occurrence,
        // comments included (external-origin / CORS guard). The live URL
        // lives in scripts/check-endpoints.sh.
        //
        // Private networks (RFC1918 192.168/16, 10/8, 172.16-31/12 and
        // RFC4193 fc00::/7, link-local fe80::/10) are deliberately NOT
        // blocked. A user who pastes a link to their home router or NAS
        // expects the link to work; the threat model here is that a
        // *malicious contract* might forge a markdown link to a LAN
        // admin panel and trick the user into clicking, which is a
        // social-engineering attack class we accept.
        try {
          var u = new URL(msg.url);
          if (u.protocol !== 'https:' && u.protocol !== 'http:') return;
          // WHATWG URL.hostname serializes an IPv6 literal WITH brackets, so
          // `http://[::1]/` has hostname `[::1]`, NOT `::1`. Strip the brackets
          // before comparing, or the `::1` arm never matches and a forged link
          // to the viewer's IPv6 loopback slips past this refusal.
          var h = u.hostname
            .toLowerCase()
            .replace(/^\[/, '')
            .replace(/\]$/, '');
          if (
            h === 'localhost' ||
            h === '127.0.0.1' ||
            h === '::1' ||
            h === '0.0.0.0'
          )
            return;
          // Honour shift-click by requesting a popup-style window feature
          // (freenet/freenet-core#3853). Firefox honours this as "open in
          // a new window"; other browsers may still open a tab, which is
          // an acceptable fallback. ctrl / meta / middle-click cannot be
          // preserved from a postMessage handler because browsers only
          // honour background-tab placement when window.open is called
          // from a direct user gesture, so we route those through the
          // same default-tab path as plain left-click.
          if (msg.shiftKey === true) {
            window.open(u.href, '_blank', 'noopener,noreferrer,popup');
          } else {
            window.open(u.href, '_blank', 'noopener,noreferrer');
          }
        } catch (e) {}
      }
      return;
    }

    if (!msg.__freenet_ws__) return;

    switch (msg.type) {
      case 'open': {
        // FAIL CLOSED (#4381): a hosted browser with no per-user token must
        // never open a socket, because that connection would land on the
        // SHARED Local namespace (cross-user contamination). The token is
        // absent over plaintext http (withheld) or on a storage/crypto
        // failure. Refuse every open while hosted+no-token — a second
        // independent barrier on top of not loading the iframe at all (see the
        // hostedNoToken block at the top of freenetBridge).
        if (hostedNoToken) {
          sendToIframe({ __freenet_ws__: true, type: 'error', id: msg.id });
          return;
        }
        // Limit concurrent connections to prevent resource exhaustion
        if (connections.size >= MAX_CONNECTIONS) {
          sendToIframe({ __freenet_ws__: true, type: 'error', id: msg.id });
          return;
        }
        // Security: only allow WebSocket connections to the local API server itself.
        // Validate protocol explicitly and compare origin.
        try {
          var u = new URL(msg.url);
          if (u.protocol !== 'ws:' && u.protocol !== 'wss:') {
            sendToIframe({ __freenet_ws__: true, type: 'error', id: msg.id });
            return;
          }
          var httpProto = u.protocol === 'wss:' ? 'https:' : 'http:';
          if (httpProto + '//' + u.host !== LOCAL_API_ORIGIN) {
            sendToIframe({ __freenet_ws__: true, type: 'error', id: msg.id });
            return;
          }
        } catch (e) {
          sendToIframe({ __freenet_ws__: true, type: 'error', id: msg.id });
          return;
        }
        // Strip any caller-supplied credentials BEFORE we inject our own, so
        // the sandboxed app can never choose its own auth/user identity by
        // putting these params on the WebSocket URL it asks us to open. This
        // matters most for `userToken`: the conditional `set` below is skipped
        // when our minted token is undefined (localStorage disabled / private
        // mode in hosted mode), and without this delete a caller-supplied
        // `userToken` (from the app, or reflected via a deep-link into the WS
        // URL) would survive and let the app pick its own per-user secret
        // namespace. The app must NEVER influence the namespace — only the
        // shell-minted token may reach the backend. `authToken` is deleted for
        // symmetric defense-in-depth even though the unconditional `set` below
        // already overrides any caller value.
        u.searchParams.delete('authToken');
        u.searchParams.delete('userToken');
        // Inject auth token into the WebSocket URL
        u.searchParams.set('authToken', authToken);
        // In hosted mode also present the durable per-user token so the node
        // can scope a per-user delegate-secret namespace (P2 of #4381). The
        // token is undefined in non-hosted mode, so the param is omitted (and,
        // combined with the delete above, the URL carries no userToken at all).
        // The `location.protocol === 'https:'` guard is a SECOND, independent
        // REFUSE-PLAINTEXT-TOKEN barrier (the first is in SHELL_USER_TOKEN_JS,
        // which never mints the token on an http page): two guards so a future
        // refactor of either site can't reopen the plaintext-leak path. The
        // shell is same-origin with the node, so `location.protocol` reflects
        // whether the shell itself was served over TLS.
        if (userToken && location.protocol === 'https:') {
          u.searchParams.set('userToken', userToken);
        }
        var ws = new WebSocket(u.toString(), msg.protocols || undefined);
        ws.binaryType = 'arraybuffer';
        connections.set(msg.id, ws);

        ws.onopen = function () {
          sendToIframe({ __freenet_ws__: true, type: 'open', id: msg.id });
        };
        ws.onmessage = function (e) {
          var transfer = e.data instanceof ArrayBuffer ? [e.data] : [];
          iframe.contentWindow.postMessage(
            {
              __freenet_ws__: true,
              type: 'message',
              id: msg.id,
              data: e.data,
            },
            '*',
            transfer,
          );
        };
        ws.onclose = function (e) {
          sendToIframe({
            __freenet_ws__: true,
            type: 'close',
            id: msg.id,
            code: e.code,
            reason: e.reason,
          });
          connections.delete(msg.id);
          // Trusted stale-token signal: the node closes a socket whose auth
          // token is stale with code AUTH_TOKEN_INVALID_CLOSE_CODE (4401). Only
          // a SERVER-initiated close carries it — the close proxy below marks
          // iframe-requested closes with `_clientClosed` and clamps app-range
          // codes, so a contract can't forge 4401 by asking the shell to close
          // its own socket. On a genuine 4401 the shell re-mints its token by
          // reloading itself (bounded, fail-closed) — no iframe request needed.
          // A hosted node at its active-user cap (#5773) closes a new user's
          // connection with the same code; that reload then gets the node's
          // busy page instead of the shell.
          if (isTrustedStaleTokenClose(e.code, ws._clientClosed)) {
            triggerRecoveryReload();
          }
        };
        ws.onerror = function () {
          sendToIframe({ __freenet_ws__: true, type: 'error', id: msg.id });
          connections.delete(msg.id);
        };
        break;
      }
      case 'send': {
        var ws = connections.get(msg.id);
        if (ws && ws.readyState === WebSocket.OPEN) {
          ws.send(msg.data);
        }
        break;
      }
      case 'close': {
        var ws = connections.get(msg.id);
        if (ws) {
          // Mark this as an iframe-requested close so the onclose handler above
          // does NOT treat its code as the node's trusted 4401 stale-token
          // signal. Also clamp any app-range (4000-4999) code the iframe asks
          // for down to a normal close, so it can't even surface 4401 to
          // onclose: two independent guards against the contract forging the
          // recovery trigger by requesting a close.
          ws._clientClosed = true;
          ws.close(clampProxiedCloseCode(msg.code), msg.reason);
          connections.delete(msg.id);
        }
        break;
      }
    }
  });

  // Forward runtime hash changes (browser back/forward, manual URL edits)
  function forwardHash() {
    if (location.hash) {
      sendToIframe({
        __freenet_shell__: true,
        type: 'hash',
        hash: location.hash.slice(0, 8192),
      });
    }
  }
  // popstate fires when the user presses back/forward. If the popped entry
  // carries our __freenet_nav__ marker, restore the iframe to the matching
  // subpage. Otherwise, fall back to forwarding the hash. See issue #3839.
  window.addEventListener('popstate', function (ev) {
    var state = ev.state;
    if (
      state &&
      state.__freenet_nav__ === true &&
      typeof state.iframePath === 'string'
    ) {
      // Security: path must still live under this contract's web prefix.
      // A stale state object from a different contract must not be able to
      // redirect the iframe elsewhere.
      if (contractPrefix && state.iframePath.indexOf(contractPrefix) === 0) {
        // No-op if the iframe is already on the target path (e.g. popstate
        // fired from a bfcache restore where iframe state was retained).
        // This avoids a spurious reload that would tear down live WebSocket
        // connections unnecessarily.
        if (
          (iframeUrl || iframe.src) !==
          new URL(state.iframePath, location.href).href
        ) {
          connections.forEach(function (ws) {
            try {
              ws.close();
            } catch (e) {}
          });
          connections.clear();
          // Replace, not push: an entry added here would cut off the
          // Forward entry the user just stepped back from (#6550).
          navigateFrame(state.iframePath);
        }
        return;
      }
    }
    forwardHash();
  });
  window.addEventListener('hashchange', forwardHash);

  // Permission prompt overlay: render a modal in the shell page's DOM
  // (outside the sandboxed iframe) whenever a delegate permission prompt
  // is pending. The shell is trusted and same-origin with the gateway, so
  // the sandboxed contract cannot reach into this DOM. See issue #3836.
  //
  // Every open Freenet tab subscribes to /permission/events/ws (a WebSocket)
  // and renders the overlay as soon as the gateway pushes a `prompt_added`
  // event. When the user responds in one tab, the gateway emits
  // `prompt_removed` and every tab dismisses its card. This was originally a
  // 3-second polling loop with a visibility-skip optimisation that caused the
  // originating tab to silently miss prompts whenever it wasn't foregrounded;
  // a pushed channel eliminates both the polling-floor latency and the
  // visibility race. It was Server-Sent Events until #5213, when per-tab SSE
  // turned out to exhaust the browser's per-origin HTTP connection budget --
  // see the full explanation at `openPermSocket` below. When the socket is
  // unavailable, fallback polling backs off and pauses while `document.hidden`
  // is true, reconciling immediately on `visibilitychange` (pushed socket
  // events are never gated on visibility).
  // perm-overlay-flow:BEGIN — the delegate permission-prompt overlay and its
  // event channel. #3836 requires that NOTHING in this whole region
  // constructs a browser Notification: delegate permission prompts must render
  // as in-page overlay cards, never as OS notifications a user can miss or
  // dismiss. The Rust guard `shell_page_permission_overlay_present_and_safe`
  // scans this marker-bounded region (NOT a code anchor), so the
  // `prompt_added`/`prompt_removed` handling below — part of the prompt-render
  // flow — is INSIDE the guarded region (#4849 F2). The legitimate
  // message-notification code (showAppNotification) sits far above BEGIN, so it
  // is outside this region and unaffected.
  var overlayRoot = null;
  // The hosted user's token for the permission routes. A hosted node requires
  // it on `/permission/pending`, `/permission/{nonce}/respond` and the
  // permission WebSocket, and shows each user only their own prompts. It is
  // sent only from a page served over https (the same rule as the app
  // WebSocket above); on a node that is not hosted `userToken` is undefined,
  // so nothing is sent and the requests are exactly as before.
  var permUserToken = permTokenFor(userToken, location);
  // Null-prototype for the same reason as removalObservedAt: a key spelled
  // `__proto__` must be an ordinary own key, not a prototype assignment that
  // makes the card unhideable and leaks into every other lookup.
  var overlayCards = Object.create(null); // nonce -> card element
  var OVERLAY_CSS =
    '#__freenet_perm_overlay{position:fixed;inset:0;z-index:2147483647;' +
    'background:rgba(8,10,14,0.62);backdrop-filter:blur(4px);' +
    '-webkit-backdrop-filter:blur(4px);display:none;align-items:center;' +
    'justify-content:center;padding:20px;overflow:auto;' +
    'font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;}' +
    '#__freenet_perm_overlay .fn-card{--bg:#0f1419;--fg:#e6e8eb;--card:#1a2028;' +
    '--accent:#2563eb;--border:#2d3748;--warn:#f59e0b;--muted:#9ca3af;' +
    'background:var(--card);color:var(--fg);border:1px solid var(--border);' +
    'border-radius:14px;padding:28px;max-width:520px;width:100%;margin:12px 0;' +
    'box-shadow:0 12px 40px rgba(0,0,0,0.5);box-sizing:border-box;}' +
    '@media (prefers-color-scheme: light){#__freenet_perm_overlay .fn-card{' +
    '--bg:#f5f5f5;--fg:#1a1a1a;--card:#ffffff;--accent:#2563eb;' +
    '--border:#d1d5db;--warn:#d97706;--muted:#6b7280;' +
    'box-shadow:0 12px 40px rgba(0,0,0,0.18);}}' +
    '#__freenet_perm_overlay .fn-header{display:flex;align-items:center;gap:12px;' +
    'margin-bottom:18px;}' +
    '#__freenet_perm_overlay .fn-icon{font-size:28px;line-height:1;}' +
    '#__freenet_perm_overlay .fn-title{font-size:18px;font-weight:600;margin:0;' +
    'color:var(--fg);}' +
    '#__freenet_perm_overlay .fn-msg-label{font-size:11px;color:var(--muted);' +
    'text-transform:uppercase;letter-spacing:0.5px;margin-bottom:6px;}' +
    '#__freenet_perm_overlay .fn-msg{font-size:15px;line-height:1.5;margin:0 0 22px 0;' +
    'padding:14px 16px;background:var(--bg);border-left:3px solid var(--warn);' +
    'border-radius:4px;white-space:pre-wrap;word-wrap:break-word;color:var(--fg);}' +
    '#__freenet_perm_overlay .fn-msg-pre{font-family:ui-monospace,SFMono-Regular,' +
    'Menlo,Monaco,Consolas,monospace;font-size:12px;line-height:1.45;' +
    'max-height:300px;overflow:auto;}' +
    '#__freenet_perm_overlay .fn-btns{display:flex;gap:10px;flex-wrap:wrap;}' +
    '#__freenet_perm_overlay .fn-btn{padding:10px 20px;border-radius:8px;' +
    'font-size:14px;cursor:pointer;flex:1;min-width:100px;font-weight:500;' +
    'border:1px solid var(--border);background:var(--card);color:var(--fg);' +
    'transition:transform 0.12s, opacity 0.12s, filter 0.12s;font-family:inherit;}' +
    '#__freenet_perm_overlay .fn-btn.primary{background:var(--accent);' +
    'color:#fff;border-color:var(--accent);}' +
    '#__freenet_perm_overlay .fn-btn:hover:not(:disabled){transform:translateY(-1px);' +
    'filter:brightness(1.08);}' +
    '#__freenet_perm_overlay .fn-btn:disabled{opacity:0.55;cursor:not-allowed;}' +
    '#__freenet_perm_overlay .fn-delegate-line{font-size:12px;color:var(--muted);' +
    'margin-top:10px;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;}' +
    '#__freenet_perm_overlay .fn-delegate-line .hash{user-select:all;}' +
    '#__freenet_perm_overlay .fn-tech{margin-top:10px;font-size:12px;color:var(--muted);}' +
    '#__freenet_perm_overlay .fn-tech summary{cursor:pointer;user-select:none;}' +
    '#__freenet_perm_overlay .fn-tech dl{margin:8px 0 0 16px;}' +
    '#__freenet_perm_overlay .fn-tech dt{font-weight:600;color:var(--fg);margin-top:6px;}' +
    '#__freenet_perm_overlay .fn-tech dd{margin:2px 0 0 0;font-family:ui-monospace,' +
    'SFMono-Regular,Menlo,Consolas,monospace;word-break:break-all;user-select:all;}' +
    '#__freenet_perm_overlay .fn-timer{margin-top:14px;font-size:12px;' +
    'color:var(--muted);text-align:center;}';
  // Default and ceiling auto-deny duration in seconds (the standalone
  // /permission/{nonce} fallback page still counts down from a fixed 60s).
  // The server enforces the real timeout and sends `remaining_secs` on each
  // prompt payload so overlay cards discovered late start from the remaining
  // window instead of a full 60s.
  var OVERLAY_AUTO_DENY_SECONDS = 60;
  function ensureOverlayRoot() {
    if (overlayRoot) return overlayRoot;
    var style = document.createElement('style');
    style.textContent = OVERLAY_CSS;
    document.head.appendChild(style);
    overlayRoot = document.createElement('div');
    overlayRoot.id = '__freenet_perm_overlay';
    overlayRoot.setAttribute('role', 'dialog');
    overlayRoot.setAttribute('aria-modal', 'true');
    overlayRoot.setAttribute('aria-label', 'Delegate permission request');
    document.body.appendChild(overlayRoot);
    // Escape-to-dismiss: routes to the last button in the most-recently-added
    // card, which (by the standard delegate convention Allow Once / Always
    // Allow / Deny) is the Deny button. If the delegate supplied a single
    // label this is a no-op — Escape just does nothing.
    document.addEventListener('keydown', function (e) {
      if (e.key !== 'Escape') return;
      if (!overlayRoot || overlayRoot.style.display === 'none') return;
      var nonces = Object.keys(overlayCards);
      if (nonces.length === 0) return;
      var nonce = nonces[nonces.length - 1];
      var card = overlayCards[nonce];
      var btns = card.querySelectorAll('button');
      if (btns.length < 2) return; // no non-primary option, ignore
      btns[btns.length - 1].click();
      e.preventDefault();
    });
    return overlayRoot;
  }
  function setText(el, text) {
    // textContent avoids any HTML interpretation of delegate-controlled
    // strings. Delegate-provided fields are never parsed as markup.
    el.textContent = text == null ? '' : String(text);
  }
  // Truncate a hash for display: first8…last5. Mirrors truncate_hash() in
  // crates/core/src/server/client_api/permission_prompts.rs so the overlay
  // and the standalone /permission/{nonce} fallback page render identically.
  // Handles multi-byte unicode by iterating Array.from(...) which gives
  // codepoints, not UTF-16 code units.
  function truncateHash(s) {
    if (typeof s !== 'string' || s.length === 0) return '';
    var chars = Array.from(s);
    if (chars.length <= 14) return s;
    return (
      chars.slice(0, 8).join('') +
      '\u2026' +
      chars.slice(chars.length - 5).join('')
    );
  }
  // Render the Caller row from the tagged caller object. Forward-compatible:
  // an unknown `kind` (e.g. a future "delegate" variant from issue #3860)
  // falls through to a neutral "Unknown caller" so the overlay does NOT
  // pretend to render an identity it doesn't understand.
  function formatCaller(caller) {
    if (!caller || typeof caller !== 'object') {
      return { display: 'No app caller', full: '' };
    }
    if (caller.kind === 'webapp' && typeof caller.hash === 'string') {
      return {
        display: 'Freenet app ' + truncateHash(caller.hash),
        full: caller.hash,
      };
    }
    if (caller.kind === 'none') {
      return { display: 'No app caller', full: '' };
    }
    return { display: 'Unknown caller', full: '' };
  }
  // perm-label:BEGIN
  // The card's authorship label. `author` is set by the node from the path
  // that raised the prompt, never from delegate output; only the node's own
  // capability prompts say "Freenet asks:". Anything else, including a
  // missing or unexpected value, is treated as delegate-authored.
  function permMessageLabel(p) {
    return p && p.author === 'node' ? 'Freenet asks:' : 'Delegate says:';
  }
  // perm-label:END

  // perm-countdown:BEGIN
  // Extracted verbatim by shell_bridge_permission_ws.test.mjs. Keep the markers.
  // Initial countdown value (in seconds) for a permission card. Uses the
  // server-supplied `remaining_secs` when present so cards discovered via
  // backed-off fallback polling or after a tab returns from hidden do not
  // overstate the time left; falls back to OVERLAY_AUTO_DENY_SECONDS otherwise.
  function overlayInitialRemaining(p) {
    if (
      p &&
      typeof p.remaining_secs === 'number' &&
      isFinite(p.remaining_secs)
    ) {
      var secs = Math.floor(p.remaining_secs);
      if (secs < 0) return 0;
      if (secs > OVERLAY_AUTO_DENY_SECONDS) return OVERLAY_AUTO_DENY_SECONDS;
      return secs;
    }
    return OVERLAY_AUTO_DENY_SECONDS;
  }

  function attachCardCountdown(card, nonce, p) {
    // Countdown anchored to a monotonic deadline (`permNow() + remaining*1000`)
    // rather than decrementing per tick, so browser timer throttling (such as
    // in a hidden tab) does not leave an existing card
    // overstating the time left. The real timeout lives server-side; on the
    // WebSocket path `prompt_removed` dismisses the card immediately on expiry,
    // while on backed-off fallback polling we schedule a single reconcile 1s
    // after reaching 0 so a dead card does not linger until the next poll
    // (up to 36s away).
    var timer = document.createElement('div');
    timer.className = 'fn-timer';
    var initial = overlayInitialRemaining(p);
    var deadline = permNow() + initial * 1000;
    function scheduleExpiryReconcile() {
      if (!fallbackPollActive || isFallbackPollPaused()) return;
      card._fnExpireReconcileId = setTimeout(function () {
        card._fnExpireReconcileId = null;
        if (
          overlayCards[nonce] === card &&
          fallbackPollActive &&
          !isFallbackPollPaused()
        ) {
          reconcileFromPending();
        }
      }, 1000);
    }
    if (initial <= 0) {
      timer.textContent = 'Auto-denied';
      scheduleExpiryReconcile();
    } else {
      timer.textContent = 'Auto-deny in ' + initial + 's';
      card._fnTimerId = setInterval(function () {
        var remaining = Math.max(0, Math.ceil((deadline - permNow()) / 1000));
        if (remaining <= 0) {
          clearInterval(card._fnTimerId);
          card._fnTimerId = null;
          timer.textContent = 'Auto-denied';
          scheduleExpiryReconcile();
          return;
        }
        timer.textContent = 'Auto-deny in ' + remaining + 's';
      }, 1000);
    }
    card.appendChild(timer);
    return timer;
  }
  // perm-countdown:END

  function createCard(p) {
    var card = document.createElement('div');
    card.className = 'fn-card';
    card.setAttribute('data-nonce', p.nonce);

    var header = document.createElement('div');
    header.className = 'fn-header';
    var icon = document.createElement('span');
    icon.className = 'fn-icon';
    icon.textContent = '\u{1F512}';
    var title = document.createElement('h1');
    title.className = 'fn-title';
    title.textContent = 'Permission Request';
    header.appendChild(icon);
    header.appendChild(title);
    card.appendChild(header);

    // "Delegate says:" authorship label is non-negotiable: a malicious
    // delegate would otherwise be able to write text like "Freenet verified
    // this request" with no way for the user to tell who authored it. The
    // text below the label is delegate-controlled; the label tells the user
    // that. See the trust-model rationale in permission_prompts.rs.
    // See `permMessageLabel` for who may be labelled as the node.
    var msgLabel = document.createElement('div');
    msgLabel.className = 'fn-msg-label';
    msgLabel.textContent = permMessageLabel(p);
    card.appendChild(msgLabel);
    // Try to render the delegate-supplied message as pretty-printed JSON
    // when it parses as JSON. Falls back to a plain paragraph for plain
    // text. The pretty form makes structured token requests legible
    // (#190) — users routinely see one-line blobs like
    //   {"token":{"max_age":"31536000 seconds","tier":"Min10"},...}
    // and have to mentally parse them to make a security decision.
    //
    // Security: still rendered via textContent (setText), so no HTML
    // interpretation. Long values are wrapped via CSS (white-space:
    // pre-wrap on .fn-msg-pre). Render is best-effort: any parse error
    // falls back to the original raw string in a <p>.
    var rawMsg = p.message || 'A delegate is requesting permission.';
    var pretty = null;
    if (typeof rawMsg === 'string' && rawMsg.length > 0) {
      var trimmed = rawMsg.trim();
      if (
        trimmed.length <= 64 * 1024 &&
        (trimmed.charAt(0) === '{' || trimmed.charAt(0) === '[')
      ) {
        try {
          var parsed = JSON.parse(trimmed);
          pretty = JSON.stringify(parsed, null, 2);
          // Cap rendered output at 16 KiB after pretty-printing so a
          // hostile delegate can't force a multi-MiB layout pass.
          if (pretty.length > 16 * 1024) {
            pretty = pretty.slice(0, 16 * 1024) + '\n…';
          }
        } catch (e) {
          pretty = null;
        }
      }
    }
    if (pretty !== null) {
      var msgPre = document.createElement('pre');
      msgPre.className = 'fn-msg fn-msg-pre';
      setText(msgPre, pretty);
      card.appendChild(msgPre);
    } else {
      var msg = document.createElement('p');
      msg.className = 'fn-msg';
      setText(msg, rawMsg);
      card.appendChild(msg);
    }

    var buttons = document.createElement('div');
    buttons.className = 'fn-btns';
    var labels =
      Array.isArray(p.labels) && p.labels.length > 0 ? p.labels : ['OK'];
    labels.forEach(function (label, idx) {
      var b = document.createElement('button');
      b.className = 'fn-btn' + (idx === 0 ? ' primary' : '');
      setText(b, label);
      b.addEventListener('click', function () {
        respondToPrompt(p.nonce, idx, card);
      });
      buttons.appendChild(b);
    });
    card.appendChild(buttons);

    // Inline truncated delegate hash, always visible. Gives the user a
    // passive anomaly signal: a returning user who recognises their
    // delegate's fingerprint can spot an impostor without expanding the
    // Technical details disclosure. Full hash is in the Technical details
    // pane below and copyable via user-select: all on .hash.
    var delegateLine = document.createElement('div');
    delegateLine.className = 'fn-delegate-line';
    var delegateLabel = document.createElement('span');
    delegateLabel.textContent = 'Delegate: ';
    delegateLine.appendChild(delegateLabel);
    var delegateHashSpan = document.createElement('span');
    delegateHashSpan.className = 'hash';
    var delegateFull = typeof p.delegate_key === 'string' ? p.delegate_key : '';
    setText(delegateHashSpan, truncateHash(delegateFull) || '(none)');
    if (delegateFull) {
      delegateHashSpan.setAttribute('title', delegateFull);
    }
    delegateLine.appendChild(delegateHashSpan);
    card.appendChild(delegateLine);

    // Technical details disclosure. Holds the full delegate hash and the
    // Caller row. Closed by default — the user's decision is timing/intent
    // ("did I just trigger this?"), not hash matching. Power users hover or
    // copy via user-select: all to audit the unabbreviated value.
    var details = document.createElement('details');
    details.className = 'fn-tech';
    var summary = document.createElement('summary');
    summary.textContent = 'Technical details';
    details.appendChild(summary);
    var dl = document.createElement('dl');
    var dtDelegate = document.createElement('dt');
    dtDelegate.textContent = 'Delegate';
    var ddDelegate = document.createElement('dd');
    setText(ddDelegate, delegateFull || '(none)');
    if (delegateFull) {
      ddDelegate.setAttribute('title', delegateFull);
    }
    var dtCaller = document.createElement('dt');
    dtCaller.textContent = 'Caller';
    var ddCaller = document.createElement('dd');
    var callerRendered = formatCaller(p.caller);
    setText(ddCaller, callerRendered.display);
    if (callerRendered.full) {
      ddCaller.setAttribute('title', callerRendered.full);
    }
    dl.appendChild(dtDelegate);
    dl.appendChild(ddDelegate);
    dl.appendChild(dtCaller);
    dl.appendChild(ddCaller);
    details.appendChild(dl);
    card.appendChild(details);

    attachCardCountdown(card, p.nonce, p);
    return card;
  }
  // Monotonic millisecond clock for the causal-ordering comparison in
  // reconcileFromPending. `Date.now()` is wall-clock and steps BACKWARDS on an
  // NTP correction, a VM resume, or a user changing the system clock; a
  // backwards step between `issuedAt` and a later `showCard` makes the card
  // look older than the request that could not have seen it, which re-opens
  // the exact prompt-destroying window the comparison exists to close.
  // `performance.now()` cannot step backwards. Fall back to Date.now() only
  // where performance is unavailable, which is no worse than before.
  function permNow() {
    return typeof performance !== 'undefined' && performance && performance.now
      ? performance.now()
      : Date.now();
  }
  // When each nonce's removal was OBSERVED, on the monotonic clock. See the
  // add-pass guard in reconcileFromPending.
  //
  // PER NONCE, not one global timestamp. A single shared stamp meant a removal
  // of ANY nonce suppressed the add of EVERY nonce, and on the `resync` path
  // that loss is permanent: resync exists precisely because the server DROPPED
  // `prompt_added` frames, so the socket will never resend them; the socket is
  // healthy, so fallback polling is stopped and there is no retry; and a
  // `prompt_removed` arriving in the few ms while resync's `/permission/pending`
  // fetch is in flight would skip the dropped prompt forever. It would sit
  // invisible until the server auto-denied it. A backgrounded tab draining a
  // churn burst is exactly what produces the lag AND exactly what delivers a
  // removal in that window, so it is the expected shape of the recovery rather
  // than a contrived race. Suppressing only the nonce actually removed keeps
  // the resurrection fix while removing the collateral.
  //
  // Bounded, and pruned against the OLDEST IN-FLIGHT request rather than a bare
  // wall-clock window. An entry only matters to a reconcile whose `issuedAt`
  // precedes it, so once no outstanding request is older than the entry, the
  // entry can never change an outcome and is safe to drop.
  //
  // A fixed window alone would be wrong in exactly the case that matters: a
  // wedged node leaves `/permission/pending` fetches outstanding for minutes
  // (they carry no timeout, and fallback polling keeps firing), so a removal
  // could be pruned while a request older than it was still in flight — and
  // that request landing afterwards would resurrect the answered prompt, the
  // very bug this map exists to prevent. The window is kept as a backstop for
  // the no-requests-in-flight case so a long-lived tab cannot accumulate
  // entries.
  //
  // The in-flight exemption is OVERRIDDEN BY ABSOLUTE AGE, per the project rule
  // that a GC exemption must either expire or be overridden. Without that
  // override this had the exact recurring shape the rule exists to catch: a
  // single `/permission/pending` fetch that never resolves freezes
  // `oldestInFlight` at that instant, every removal recorded afterwards
  // satisfies `at >= oldestInFlight` forever, and neither the record map nor
  // the in-flight list can ever shrink again — a sustained node hang would turn
  // this into unbounded per-tab growth for the rest of the session rather than
  // for the hang's duration.
  //
  // So a request outstanding longer than the hard bound is treated as DEAD and
  // dropped from the in-flight list: no real response is coming, and its
  // absence lets `oldestInFlight` advance so records become collectable again.
  // Records themselves get the same absolute override as a second line of
  // defence, so neither structure depends on the other being correct.
  //
  // `Object.create(null)`: no prototype, so a nonce spelled `__proto__` or
  // `constructor` is an ordinary own key and cannot reach Object.prototype.
  // Nonces are 32 hex chars today, but this must not depend on that.
  // perm-removal-memory:BEGIN
  // Extracted and RUN by shell_bridge_permission_ws.test.mjs. It used to
  // re-implement these in the harness, which meant every test of the last two
  // rounds asserted properties of the duplicate: deleting the real guard,
  // never stamping, or reverting the whole in-flight prune all left the suite
  // green. Keep the markers, and never satisfy one of these names from the
  // test side again.
  var REMOVAL_MEMORY_MS = 60000;
  var REMOVAL_MEMORY_HARD_MS = 600000;
  var removalObservedAt = Object.create(null);
  // `issuedAt` of every reconcile whose response has not landed yet.
  var reconcilesInFlight = [];
  function noteReconcileStarted(issuedAt) {
    reconcilesInFlight.push(issuedAt);
  }
  function noteReconcileFinished(issuedAt) {
    var i = reconcilesInFlight.indexOf(issuedAt);
    if (i >= 0) reconcilesInFlight.splice(i, 1);
  }
  function noteRemovalObserved(nonce) {
    var now = permNow();
    if (typeof nonce === 'string') removalObservedAt[nonce] = now;
    // Drop dead requests FIRST, so the floor they hold can advance.
    var live = [];
    var oldestInFlight = Infinity;
    for (var i = 0; i < reconcilesInFlight.length; i++) {
      var t = reconcilesInFlight[i];
      if (now - t > REMOVAL_MEMORY_HARD_MS) continue;
      live.push(t);
      if (t < oldestInFlight) oldestInFlight = t;
    }
    reconcilesInFlight = live;
    for (var k in removalObservedAt) {
      var at = removalObservedAt[k];
      // Past the absolute bound: collected regardless of what is in flight.
      if (now - at > REMOVAL_MEMORY_HARD_MS) {
        delete removalObservedAt[k];
        continue;
      }
      // Still able to affect an outstanding request: keep.
      if (at >= oldestInFlight) continue;
      if (now - at > REMOVAL_MEMORY_MS) delete removalObservedAt[k];
    }
  }
  function removalObservedSince(nonce, since) {
    var at = removalObservedAt[nonce];
    return at !== undefined && at >= since;
  }
  // perm-removal-memory:END
  function showCard(nonce, card) {
    var root = ensureOverlayRoot();
    root.appendChild(card);
    root.style.display = 'flex';
    // When this card became visible. `reconcileFromPending` compares against
    // it so a snapshot taken BEFORE the card existed cannot hide it. See the
    // causal-ordering note there.
    card._fnShownAt = permNow();
    overlayCards[nonce] = card;
    // Move keyboard focus to the primary button so Enter/Space answer the
    // prompt without requiring a mouse click.
    var primary = card.querySelector('.fn-btn.primary');
    if (primary && typeof primary.focus === 'function') {
      try {
        primary.focus();
      } catch (e) {}
    }
  }
  // perm-hide-card:BEGIN
  // Extracted verbatim by shell_bridge_permission_ws.test.mjs. Keep the markers.
  function hideCard(nonce) {
    // Note the removal BEFORE the early return. Every removal path funnels
    // here — the socket's `prompt_removed`, the 404 from `/respond` meaning
    // another tab answered, and reconcile's own hide pass — so this one line
    // is what keeps `reconcileFromPending`'s add-pass staleness check honest.
    // Above the return on purpose: a `prompt_removed` for a nonce this tab
    // never rendered is still an OBSERVED removal, and it is exactly the case
    // a stale snapshot would otherwise resurrect.
    noteRemovalObserved(nonce);
    var card = overlayCards[nonce];
    if (!card) return;
    if (card._fnTimerId) {
      clearInterval(card._fnTimerId);
      card._fnTimerId = null;
    }
    if (card._fnExpireReconcileId) {
      clearTimeout(card._fnExpireReconcileId);
      card._fnExpireReconcileId = null;
    }
    if (card.parentNode) card.parentNode.removeChild(card);
    delete overlayCards[nonce];
    if (overlayRoot && Object.keys(overlayCards).length === 0) {
      overlayRoot.style.display = 'none';
    }
  }
  // perm-hide-card:END
  // perm-respond:BEGIN
  // Extracted verbatim by shell_bridge_permission_ws.test.mjs. Keep the markers.
  function respondToPrompt(nonce, index, card) {
    var btns = card.querySelectorAll('button');
    btns.forEach(function (b) {
      b.disabled = true;
      b.style.opacity = '0.5';
    });
    var respondHeaders = permAuthHeaders(permUserToken);
    respondHeaders['Content-Type'] = 'application/json';
    fetch('/permission/' + encodeURIComponent(nonce) + '/respond', {
      method: 'POST',
      headers: respondHeaders,
      body: JSON.stringify({ index: index }),
    })
      .then(function (r) {
        // 404 means another tab already answered (or it auto-denied) — hide
        // the overlay here as well so the user isn't staring at a dead button.
        if (r.ok || r.status === 404) {
          hideCard(nonce);
        } else {
          btns.forEach(function (b) {
            b.disabled = false;
            b.style.opacity = '1';
          });
        }
      })
      .catch(function () {
        btns.forEach(function (b) {
          b.disabled = false;
          b.style.opacity = '1';
        });
      });
  }
  // perm-respond:END
  // Snapshot the current pending list and reconcile against the open overlay
  // cards. Used for initial bootstrap, on `resync` events when a subscriber
  // lagged, and as a fallback while the socket is down or reconnecting.
  //
  // The hide pass is gated on CAUSAL ORDERING, not recency, and that gate is
  // load-bearing: without it this function silently and permanently destroys
  // live prompts. The fetch is async and nothing cancels an in-flight one, so
  // the sequence below is reachable on an ordinary node restart:
  //
  //   1. socket closes -> startFallbackPoll() issues fetch F1 (node is
  //      restarting, so F1 is slow)
  //   2. socket reconnects -> onopen calls stopFallbackPoll(), which clears
  //      the poll timer but cannot cancel F1, still in flight
  //   3. prompt X is raised and arrives over the socket -> showCard(X)
  //   4. F1 resolves carrying the PRE-restart list, which has no X -> X is
  //      hidden, with a healthy socket and no poll running to re-add it
  //
  // X then auto-denies at the server timeout and the user never sees it. A
  // generation counter would fix "stale response wins" but NOT step 3->4,
  // because F1 is the newest response at the moment it lands. Comparing each
  // card's `_fnShownAt` against when this request was ISSUED is what makes it
  // correct: a snapshot taken before the card existed can never hide it.
  // perm-reconcile:BEGIN
  // Extracted verbatim by shell_bridge_permission_ws.test.mjs, which runs it
  // against injected `fetch` / `permNow` / card helpers. Keep the markers.
  // Monotonic sequence numbers for /permission/pending reconciles. Ordering
  // snapshots by an integer counter (rather than permNow() timestamps) avoids
  // same-tick ties under coarse browser timers and backward Date.now() steps.
  // If an older in-flight fetch (for example, started just before a tab hid)
  // lands after a newer reconcile (on visibilitychange) has already applied,
  // discard the stale snapshot so it cannot resurrect a prompt that expired
  // while hidden without ever being rendered on this tab. Only valid array
  // responses advance `lastAppliedReconcileSeq`, so a failed newer fetch cannot
  // suppress an older valid snapshot.
  var reconcileSeq = 0;
  var lastAppliedReconcileSeq = 0;

  function reconcileFromPending() {
    var issuedAt = permNow();
    var seq = ++reconcileSeq;
    var pending;
    try {
      pending = fetch('/permission/pending', {
        headers: permAuthHeaders(permUserToken),
      });
    } catch (err) {
      // A SYNCHRONOUS throw must not leave a registration behind. Registering
      // before the call meant such a throw skipped the deregistering `.then`
      // entirely and that entry pinned the prune floor forever.
      return;
    }
    // Registered only once the request actually exists, so every registration
    // has a matching deregistration path.
    noteReconcileStarted(issuedAt);
    pending
      .then(function (r) {
        return r.json();
      })
      .then(function (prompts) {
        if (!Array.isArray(prompts)) return;
        if (seq < lastAppliedReconcileSeq) return;
        lastAppliedReconcileSeq = seq;
        var seen = Object.create(null);
        // The ADD pass needs the mirror of the hide pass's causal check. A
        // stale snapshot can otherwise RESURRECT a prompt that was answered
        // after the request went out: F1 is issued and sees X; X is answered
        // in another tab; F1 lands, X is absent from overlayCards, so X is
        // shown again. With a healthy socket nothing then removes the ghost,
        // and the user is looking at a delegate-authored security prompt for a
        // dead nonce until they click it (404 -> hide) or the socket cycles.
        //
        // Skip only the nonce whose OWN removal this snapshot could not have
        // seen. Suppressing every add on any removal is what created a
        // permanent loss on the resync path; see removalObservedAt.
        prompts.forEach(function (p) {
          if (!p || typeof p.nonce !== 'string') return;
          seen[p.nonce] = true;
          if (overlayCards[p.nonce]) return;
          if (removalObservedSince(p.nonce, issuedAt)) return;
          showCard(p.nonce, createCard(p));
        });
        Object.keys(overlayCards).forEach(function (nonce) {
          if (seen[nonce]) return;
          var card = overlayCards[nonce];
          // Only hide what this snapshot could actually have observed.
          // `>=`, not `>`. With `permNow()` on `performance.now()` — a
          // sub-millisecond float — an exact tie is essentially unreachable, so
          // this is about which way to resolve one if it ever happens rather
          // than a case we expect. Keep the card: the two errors are not
          // symmetric. A card kept one beat too long is corrected by the next
          // event or reconcile; a card hidden wrongly destroys a live security
          // prompt outright.
          if (card && card._fnShownAt >= issuedAt) return;
          hideCard(nonce);
        });
      })
      .catch(function () {})
      // Deregister on EVERY outcome — including the non-array early return and
      // a rejected fetch — or a single failure would pin the prune floor
      // forever and the map would grow without bound.
      .then(function () {
        noteReconcileFinished(issuedAt);
      });
  }
  // perm-reconcile:END

  // Open a WebSocket so prompts appear with no polling delay and on every
  // open Freenet tab regardless of foreground/background state.
  //
  // Why a WebSocket rather than Server-Sent Events (#5213): every open tab
  // holds this channel for its entire life, and every Freenet app is served
  // from the SAME origin. Over SSE that permanently consumed one of the
  // browser's ~6 HTTP/1.1 connections per origin PER TAB, so at six open tabs
  // the budget was gone and a seventh tab's own document, wasm and asset
  // requests queued behind the held-open streams forever. Nothing errored, so
  // no fallback fired and the app sat on "Loading..." indefinitely. Browsers
  // pool WebSockets separately and far more generously (~255 per profile in
  // Chrome, 200 in Firefox), so this channel no longer competes with page
  // loads. Do NOT move this back onto a long-lived HTTP request.
  //
  // Unlike EventSource, a WebSocket does NOT auto-reconnect, so we reconnect
  // ourselves with exponential backoff plus jitter. While disconnected we run
  // a /permission/pending fallback poll with exponential backoff (3s to 30s
  // nominal, at most 36s with +/-20% jitter) while visible, and pause while
  // the tab is hidden (reconciling
  // immediately on visibilitychange), so a tab whose socket fails (node
  // restart, cap rejection, transient error) still receives prompt updates
  // without hammering the server. The poll stops as soon as the socket
  // re-opens, and every (re)connect re-bootstraps from /permission/pending so
  // nothing is missed across the gap.
  // Reconnect state. Backoff starts at 1s and doubles to a 30s ceiling,
  // reset to 1s once the socket has proved stable. A hosted shell that has
  // failed many times in a row backs off further; see permReconnectCeiling.
  // perm-ws-machine:BEGIN — the stateful half of the permission-event socket:
  // connection state, reconnect scheduling, and the open/close transitions.
  // shell_bridge_permission_ws.test.mjs extracts this whole region and runs it
  // against stubbed `WebSocket`/timers/`fetch`, so the reconnect behaviour is
  // tested rather than merely name-pinned. Everything this region needs from
  // outside (showCard/hideCard/createCard/overlayCards/reconcileFromPending/
  // document/location/permUserToken) is referenced but not defined here, and
  // the test supplies those.
  // The idempotency guard in startFallbackPoll is load-bearing: openPermSocket
  // starts the poll before the handshake resolves AND onclose starts it again,
  // so every retry cycle calls this twice. scheduleNextFallbackPoll's handle
  // guard prevents overlapping timers, while startFallbackPoll's active guard
  // prevents each retry cycle from firing a redundant immediate reconcile.
  // stopFallbackPoll must also clear any armed timer so an open/close flap
  // cannot leave an orphaned chain running. Kept inside the marker region so
  // the test drives the REAL timer bookkeeping rather than a stub.
  //
  // Backoff and visibility pausing: while disconnected (or refused at a hosted
  // node's subscriber cap), polling chains setTimeout with exponential backoff
  // from 3s up to 30s nominal (at most 36s with +/-20% jitter, still below the
  // 60s prompt auto-deny timeout). Polling pauses while document.hidden is true
  // so background tabs issue zero fallback polls (a socket that actually opens
  // still runs its one-shot onopen bootstrap reconcile); when the tab becomes
  // visible again it reconciles immediately and resumes from 3s.
  var fallbackPollHandle = null;
  var fallbackPollActive = false;
  var FALLBACK_POLL_INITIAL = 3000;
  var FALLBACK_POLL_MAX = 30000;
  var fallbackPollDelay = FALLBACK_POLL_INITIAL;

  function isFallbackPollPaused() {
    return typeof document !== 'undefined' && document.hidden === true;
  }

  function scheduleNextFallbackPoll() {
    if (
      !fallbackPollActive ||
      fallbackPollHandle !== null ||
      isFallbackPollPaused()
    ) {
      return;
    }
    var jittered = permReconnectJitter(fallbackPollDelay, Math.random());
    fallbackPollDelay = nextPermReconnectDelay(
      fallbackPollDelay,
      FALLBACK_POLL_MAX,
    );
    fallbackPollHandle = setTimeout(function () {
      fallbackPollHandle = null;
      if (!fallbackPollActive || isFallbackPollPaused()) return;
      scheduleNextFallbackPoll();
      reconcileFromPending();
    }, jittered);
  }

  function startFallbackPoll() {
    if (fallbackPollActive) return;
    fallbackPollActive = true;
    if (isFallbackPollPaused()) return;
    scheduleNextFallbackPoll();
    reconcileFromPending();
  }

  function stopFallbackPoll() {
    fallbackPollActive = false;
    if (fallbackPollHandle === null) return;
    clearTimeout(fallbackPollHandle);
    fallbackPollHandle = null;
  }

  function handleFallbackVisibilityChange() {
    if (isFallbackPollPaused()) {
      if (fallbackPollHandle !== null) {
        clearTimeout(fallbackPollHandle);
        fallbackPollHandle = null;
      }
      return;
    }
    if (!fallbackPollActive || fallbackPollHandle !== null) return;
    fallbackPollDelay = FALLBACK_POLL_INITIAL;
    scheduleNextFallbackPoll();
    reconcileFromPending();
  }
  var permSocket = null;
  var permReconnectDelay = 1000;
  var permReconnectHandle = null;
  var permStableTimer = null;
  var PERM_RECONNECT_MAX = 30000;
  // How long a socket must stay open before we treat it as healthy and reset
  // the backoff. See the note in `onopen`.
  var PERM_STABLE_AFTER = 10000;
  var permConsecutiveFailures = 0;
  var PERM_WARN_AFTER_FAILURES = 5;
  // The tenth failure comes about two and a half minutes after the first, and
  // the first wait longer than 30s starts 30s after that: longer than a node
  // restart takes.
  var PERM_REFUSED_AFTER_FAILURES = 10;
  var PERM_RECONNECT_REFUSED_MAX = 300000;

  // perm-ws-decisions:BEGIN — pure helpers for the permission WebSocket,
  // extracted so shell_bridge_permission_ws.test.mjs can exercise them
  // directly. Keep them free of DOM/global access: everything they need
  // arrives as an argument, which is what makes them testable at all.
  //
  // This block must stay NESTED INSIDE `perm-overlay-flow`. Hoisting these
  // pure helpers to module scope is the obvious next refactor, and it would
  // break the #4849 F2 guard: every remaining prompt-added / prompt-removed
  // event-name literal inside the guarded region now lives in
  // `permEventAction` below, and F2's non-vacuity check asserts the region
  // still contains them. (Written WITHOUT the quoted literals on purpose —
  // spelling them here makes the pin match its own signpost and pass
  // vacuously, which is the self-match class AGENTS.md says has shipped
  // twice.) It fails loudly, but the message points at the guard
  // rather than at the move, so this note is the signpost.
  function permSocketUrl(loc, token) {
    // Derive the scheme from the page so a TLS-served shell upgrades to wss
    // rather than tripping the browser's mixed-content block.
    var scheme = loc.protocol === 'https:' ? 'wss://' : 'ws://';
    var url = scheme + loc.host + '/permission/events/ws';
    // The hosted user's token rides in the query, since a browser cannot set
    // a header on a WebSocket handshake. Never on a ws:// URL.
    if (token && loc.protocol === 'https:') {
      url += '?userToken=' + encodeURIComponent(token);
    }
    return url;
  }

  // The token the shell may present on the permission routes: the hosted
  // user's token, and only on a page served over https.
  function permTokenFor(token, loc) {
    return token && loc.protocol === 'https:' ? token : null;
  }

  // Headers for a permission-route fetch: the hosted user's token when there
  // is one. A fresh object each call, so a caller may add to it.
  function permAuthHeaders(token) {
    var headers = {};
    if (token) headers['X-Freenet-User-Token'] = token;
    return headers;
  }

  // Exponential backoff with a ceiling. Separate from the jitter below so the
  // growth curve can be asserted without a stubbed RNG.
  function nextPermReconnectDelay(current, max) {
    return Math.min(current * 2, max);
  }

  // The backoff ceiling. A hosted node at its subscriber limit refuses every
  // extra tab for as long as it is open, and there can be thousands, so a
  // hosted shell that keeps failing slows to one try in five minutes. While
  // visible it still polls with backoff up to 30s nominal (at most 36s with
  // jitter), so while polls succeed, prompts still arrive before the 60s
  // timeout. The browser does not
  // say why a socket failed, so an outage of several minutes slows it too, and
  // the tab then polls for up to six minutes after the node is back. A shell on the
  // user's own node keeps 30s: that node opens a browser window for a prompt
  // when it sees no tab connected, so its tabs must come back soon after a
  // restart.
  function permReconnectCeiling(hosted, failures) {
    return hosted && failures >= PERM_REFUSED_AFTER_FAILURES
      ? PERM_RECONNECT_REFUSED_MAX
      : PERM_RECONNECT_MAX;
  }

  // +/-20% jitter so every tab recovering from one node restart doesn't
  // reconnect in lockstep and hammer the subscriber cap. `rand` is
  // `Math.random()`'s output, passed in so the spread is testable.
  function permReconnectJitter(delay, rand) {
    return delay * (0.8 + rand * 0.4);
  }

  // Classify one inbound envelope. Returns the action the imperative wrapper
  // should take, so malformed or delegate-controlled payloads are rejected in
  // one auditable place rather than across three branches. Event names and
  // `data` shapes are identical to the SSE stream this replaced; only the
  // framing differs (the name rides inside the JSON envelope because a
  // WebSocket frame has no `event:` slot).
  function permEventAction(envelope) {
    if (!envelope || typeof envelope.event !== 'string')
      return { action: 'ignore' };
    var data = envelope.data;
    if (envelope.event === 'resync') return { action: 'resync' };
    if (
      envelope.event === 'prompt_added' ||
      envelope.event === 'prompt_removed'
    ) {
      if (!data || typeof data.nonce !== 'string') return { action: 'ignore' };
      return {
        action: envelope.event === 'prompt_added' ? 'add' : 'remove',
        nonce: data.nonce,
        data: data,
      };
    }
    return { action: 'ignore' };
  }
  // perm-ws-decisions:END

  function handlePermEnvelope(envelope) {
    var decision = permEventAction(envelope);
    if (decision.action === 'add') {
      if (overlayCards[decision.nonce]) return;
      showCard(decision.nonce, createCard(decision.data));
    } else if (decision.action === 'remove') {
      hideCard(decision.nonce);
    } else if (decision.action === 'resync') {
      // The server emits `resync` when its broadcast channel laps a slow
      // subscriber. Reconcile from the polling endpoint instead of clearing
      // first: the reconcile path's diff already adds new cards and hides
      // ones that disappeared, with no flicker on cards that survive.
      reconcileFromPending();
    }
  }

  function schedulePermReconnect() {
    if (permReconnectHandle !== null) return;
    // Make a persistently degraded tab diagnosable. A tab stuck on fallback
    // polling (a proxy eating the upgrade, a node stuck at the subscriber cap,
    // a downgraded node with no /ws route) still shows prompts while visible,
    // so it is otherwise indistinguishable from a healthy one. #5213 was hard
    // to find for exactly that reason: nothing errored, so nothing surfaced.
    // One line at a threshold, not per attempt, so it cannot become its own
    // noise.
    permConsecutiveFailures++;
    if (permConsecutiveFailures === PERM_WARN_AFTER_FAILURES) {
      try {
        console.warn(
          'Freenet: permission-event WebSocket has failed ' +
            PERM_WARN_AFTER_FAILURES +
            ' times; falling back to polling. Prompts still work while this tab is visible, with backoff up to 30s.',
        );
      } catch (e) {}
    }
    var jittered = permReconnectJitter(permReconnectDelay, Math.random());
    permReconnectHandle = setTimeout(function () {
      permReconnectHandle = null;
      openPermSocket();
    }, jittered);
    permReconnectDelay = nextPermReconnectDelay(
      permReconnectDelay,
      permReconnectCeiling(permUserToken !== null, permConsecutiveFailures),
    );
  }

  function openPermSocket() {
    // Poll FIRST, and let `onopen` stop it. The poll is the fallback safety
    // net while visible and the socket is the accelerator, which is what this design claims
    // to be. Starting it only from `onclose` left one gap: if the upgrade
    // HANGS rather than fails — a reverse proxy swallowing `Upgrade:`, the
    // common WebSocket-through-proxy failure — no close event fires, so a tab
    // showed no prompts and ran no poll until the browser's own handshake
    // timeout. This also covers the initial bootstrap, since startFallbackPoll
    // reconciles immediately.
    startFallbackPoll();
    // Retire any previous socket BEFORE opening a new one. The identity guard
    // on `onclose` exists for the case where a future trigger opens a second
    // socket, but on its own it makes that case WORSE: the guard's early
    // return also skips the `permStableTimer` cleanup, so socket A's timer
    // outlives A, fires, and both resets the backoff for a dead socket and
    // nulls the handle belonging to socket B — silently defeating the
    // anti-flap protection in precisely the scenario the guard names. Clearing
    // here means the invariant holds however this function comes to be called.
    if (permStableTimer !== null) {
      clearTimeout(permStableTimer);
      permStableTimer = null;
    }
    // A pending reconnect is deliberately LEFT ARMED. Two reviewers reached
    // opposite conclusions here and the tiebreak is which failure self-heals:
    //
    //   clearing it   — a hung upgrade (no open, no close: the common
    //                   WebSocket-through-proxy failure this file names above)
    //                   leaves no pending retry at all, so the tab sits on
    //                   fallback polling for the rest of its life.
    //   leaving it    — the stale timer may fire and close a HEALTHY socket,
    //                   which immediately triggers onclose -> reconnect. One
    //                   wasted cycle, then back to normal.
    //
    // Permanent degradation loses to a transient blip, so the timer stays. The
    // completing half, if a socket-opening `visibilitychange` or `online`
    // trigger is ever added, is a handshake watchdog rather than clearing this.
    if (permSocket !== null) {
      var stale = permSocket;
      permSocket = null;
      try {
        stale.close();
      } catch (err) {}
    }
    var sock;
    try {
      sock = new WebSocket(permSocketUrl(location, permUserToken));
    } catch (err) {
      // Constructor throws on a malformed URL or a blocked scheme. Treat it
      // exactly like a dropped socket: the poll is already running, so just
      // schedule the retry.
      schedulePermReconnect();
      return;
    }
    permSocket = sock;
    sock.onopen = function () {
      stopFallbackPoll();
      reconcileFromPending();
      // Reset the backoff only once the socket has PROVEN stable, not the
      // instant it opens. A peer that accepts the upgrade and drops it
      // immediately (a reverse proxy that half-supports WebSockets) would
      // otherwise pin the cycle at open -> reset to 1s -> close -> retry in
      // ~1s, forever, with no growth and two /permission/pending fetches per
      // cycle. That is the same shape of silent unbounded loop as #5213.
      permStableTimer = setTimeout(function () {
        permStableTimer = null;
        permReconnectDelay = 1000;
        fallbackPollDelay = FALLBACK_POLL_INITIAL;
        // Reset the failure counter HERE, with the backoff, not on bare open.
        // Resetting it the instant the socket opened meant the accept-then-drop
        // case — the exact scenario the stability window exists for — grew the
        // backoff as intended but never reached PERM_WARN_AFTER_FAILURES, so a
        // permanently degraded tab stayed undiagnosable.
        permConsecutiveFailures = 0;
      }, PERM_STABLE_AFTER);
    };
    sock.onmessage = function (e) {
      try {
        handlePermEnvelope(JSON.parse(e.data));
      } catch (err) {}
    };
    // Recovery is driven from `close` alone. The socket always fires `close`
    // after `error`, so handling both would double-schedule the reconnect and
    // halve the effective backoff.
    //
    // Everything here is inside the identity guard. Only the CURRENT socket's
    // close may drive recovery: if a future trigger that opens a socket (such
    // as an `online` handler or a socket-opening `visibilitychange` handler)
    // ever opens a second socket,
    // a stale socket's close would otherwise schedule a reconnect that
    // orphans the live one, leaking a server-side slot until its send timeout.
    sock.onclose = function () {
      if (permSocket !== sock) return;
      permSocket = null;
      if (permStableTimer !== null) {
        clearTimeout(permStableTimer);
        permStableTimer = null;
      }
      startFallbackPoll();
      schedulePermReconnect();
    };
  }
  if (typeof document !== 'undefined' && document.addEventListener) {
    document.addEventListener(
      'visibilitychange',
      handleFallbackVisibilityChange,
    );
  }
  // perm-ws-machine:END

  if (typeof WebSocket !== 'undefined') {
    // openPermSocket starts the fallback poll itself, which also performs the
    // initial bootstrap reconcile, so there is no separate bootstrap call
    // here and no redundant fetch per retry.
    openPermSocket();
  } else {
    // WebSocket missing in some embedded webviews; use the fallback poll so
    // users on those clients still see prompts while the tab is visible.
    startFallbackPoll();
  }
  // perm-overlay-flow:END
}
