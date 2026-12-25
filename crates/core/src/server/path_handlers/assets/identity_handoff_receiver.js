// Hosted identity handoff, receiving side (server/identity_handoff.rs).
//
// Injected into the shell page only in hosted mode, and only when the page's
// own origin is listed in `identity-handoff-origins`. A browser that has no
// access key on this origin yet asks the node's handoff source origins (for
// example https://web.freenet.org and https://try.freenet.org, where the user
// may already have one) for their key before minting a fresh one, so the user
// keeps their data when they open another hostname of the same node.
//
// `sourceOrigins` is in order of preference. All are asked at the same time,
// each in its own frame and with its own limits, so several sources take no
// longer than the slowest one. A source's key is used once every source before
// it has answered without a key or run out of time.
//
// `done` is always called exactly once, and it is called synchronously when
// nothing needs to be fetched, so a shell that already has a key is not
// delayed. Otherwise the wait for a source ends when its reply arrives,
// REPLY_GRACE_MS after its frame has loaded without a reply, or
// LOAD_TIMEOUT_MS after it started if the frame never loads. A 404, a page that never answers and a
// failed load all count as loaded: browsers fire no `error` on an iframe,
// they show an error page and fire `load`. The caller then loads or mints
// the key as on any other origin.
//
// A key already stored here is never overwritten. The handoff runs once per
// origin: MARK_KEY records that it ran, whatever the outcome, so after
// "New ID" (hosted_bar.js, which also sets MARK_KEY) the shell mints a fresh
// key instead of fetching the old one again. If that one attempt fails or is
// too slow, the browser gets a fresh identity on this origin; the user can
// recover the old one with Restore, using the key exported on the source.
function freenetIdentityHandoff(sourceOrigins, done) {
  'use strict';
  var TOKEN_KEY = '__freenet_user_token__';
  var MARK_KEY = '__freenet_identity_handoff__';
  var HANDOFF_PATH = '/v1/hosted/handoff';
  var LOAD_TIMEOUT_MS = 5000;
  var REPLY_GRACE_MS = 1000;

  // identity-handoff:BEGIN - pure; extracted verbatim and unit-tested by
  // identity_handoff.test.mjs. Keep it pure (params/locals only).
  function isPlausibleToken(t) {
    // Minted keys are base58 (43 or 44 characters), older ones hex, and a
    // restored key is whatever the user pasted, trimmed. All are printable
    // ASCII without spaces. Anything else is refused.
    return typeof t === 'string' && /^[\x21-\x7e]{1,1024}$/.test(t);
  }

  // What a message means to the waiting shell:
  //   undefined - not the reply (another window, another origin, another
  //               message): ignore it and keep waiting;
  //   null      - the reply, carrying no usable key: stop waiting;
  //   a string  - the reply's key.
  // The reply is accepted only from the source origin AND from the window of
  // the frame this shell created, so neither another origin nor another frame
  // of the source origin can plant a key or end the wait.
  function classifyReply(data, origin, fromHandoffFrame, source) {
    if (!fromHandoffFrame || origin !== source) return undefined;
    if (!data || typeof data !== 'object') return undefined;
    if (data.type !== 'freenet-identity-handoff') return undefined;
    return isPlausibleToken(data.token) ? data.token : null;
  }

  // The outcome of the sources' answers so far, in order of preference. Each
  // is undefined (still waiting), null (no key) or a key. Returns undefined to
  // keep waiting, null when no source has a key, or the key to use. A key from
  // a later source has to wait for the earlier ones.
  function pickKey(answers) {
    for (var i = 0; i < answers.length; i++) {
      if (answers[i] !== null) return answers[i];
    }
    return null;
  }
  // identity-handoff:END

  var called = false;
  function finish() {
    if (called) return;
    called = true;
    done();
  }

  // The server never lists this page's own origin; skip it here too.
  var sources = sourceOrigins.filter(function (origin) {
    return origin !== location.origin;
  });
  // The key is only ever read or minted on https (see shell_user_token.js).
  if (location.protocol !== 'https:' || sources.length === 0) {
    finish();
    return;
  }
  try {
    if (localStorage.getItem(TOKEN_KEY) || localStorage.getItem(MARK_KEY)) {
      finish();
      return;
    }
  } catch (e) {
    finish();
    return;
  }

  // Per source, by index: its answer (see pickKey), and its frame and timer.
  var answers = sources.map(function () {
    return undefined;
  });
  var asks = [];
  function onMessage(ev) {
    asks.forEach(function (ask, i) {
      if (called || answers[i] !== undefined) return;
      var fromFrame =
        !!ask.frame.contentWindow && ev.source === ask.frame.contentWindow;
      var token = classifyReply(ev.data, ev.origin, fromFrame, sources[i]);
      if (token !== undefined) settle(i, token);
    });
  }
  function stopAsking(ask) {
    clearTimeout(ask.timer);
    if (ask.frame.parentNode) ask.frame.parentNode.removeChild(ask.frame);
  }
  function settle(i, answer) {
    if (called || answers[i] !== undefined) return;
    answers[i] = answer;
    stopAsking(asks[i]);
    var token = pickKey(answers);
    if (token !== undefined) end(token);
  }
  function end(token) {
    asks.forEach(stopAsking);
    window.removeEventListener('message', onMessage);
    try {
      // Another tab of this origin may have stored a key meanwhile; keep it.
      if (token && !localStorage.getItem(TOKEN_KEY)) {
        localStorage.setItem(TOKEN_KEY, token);
      }
    } catch (e) {}
    try {
      localStorage.setItem(MARK_KEY, '1');
    } catch (e) {}
    finish();
  }
  function askSource(source, i) {
    var frame = document.createElement('iframe');
    var ask = { frame: frame, timer: null };
    asks[i] = ask;
    function giveUp() {
      settle(i, null);
    }
    frame.addEventListener('load', function () {
      // Asking first, rather than having the source post on load, lets the
      // source answer to `event.origin` and only to its own parent, without
      // relying on `location.ancestorOrigins` (absent in Firefox).
      if (called || answers[i] !== undefined || !frame.contentWindow) return;
      // From here only a short wait for the reply remains.
      clearTimeout(ask.timer);
      ask.timer = setTimeout(giveUp, REPLY_GRACE_MS);
      frame.contentWindow.postMessage(
        { type: 'freenet-identity-handoff-request' },
        source,
      );
    });
    frame.setAttribute('aria-hidden', 'true');
    frame.setAttribute('tabindex', '-1');
    frame.setAttribute('referrerpolicy', 'no-referrer');
    frame.style.display = 'none';
    // Set src before appendChild: some engines fire `load` for about:blank
    // otherwise, and the reply grace would replace the load limit too early.
    frame.src = source + HANDOFF_PATH;
    ask.timer = setTimeout(giveUp, LOAD_TIMEOUT_MS);
    document.body.appendChild(frame);
  }

  window.addEventListener('message', onMessage);
  sources.forEach(askSource);
}
