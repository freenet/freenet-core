// Hosted identity handoff, source side (server/identity_handoff.rs).
//
// Runs in the page served at /v1/hosted/handoff on the handoff source origin
// (for example https://try.freenet.org). A shell on one of the allowed
// receiving origins loads this page in a hidden iframe and asks for the
// access key stored on this origin. The page answers only:
//   - when it is itself on the source origin,
//   - to its own parent window (never to another frame or an opener), and
//   - when that parent's origin is in the allowlist, and then only with
//     `postMessage(..., <that exact origin>)`.
// The response header `Content-Security-Policy: frame-ancestors <allowlist>`
// keeps the page from loading in any other parent in the first place; the
// checks here hold even where that header is not enforced.
//
// It never mints a key: a visitor with none on this origin gets `token: null`.
function freenetIdentityHandoffSource(sourceOrigin, allowedOrigins) {
  'use strict';
  var TOKEN_KEY = '__freenet_user_token__';

  // identity-handoff-source:BEGIN - pure; extracted verbatim and unit-tested
  // by identity_handoff.test.mjs. Keep it pure (params/locals only).
  function isPlausibleToken(t) {
    // Same check as the receiving side (identity_handoff_receiver.js).
    return typeof t === 'string' && /^[\x21-\x7e]{1,1024}$/.test(t);
  }

  // The reply to a request, or null when the request must be ignored.
  // `readStoredToken` is called only once every check has passed.
  function handoffReply(data, origin, fromParent, allowed, readStoredToken) {
    if (!fromParent) return null;
    if (!data || typeof data !== 'object') return null;
    if (data.type !== 'freenet-identity-handoff-request') return null;
    if (typeof origin !== 'string' || allowed.indexOf(origin) === -1) {
      return null;
    }
    var t = readStoredToken();
    return {
      type: 'freenet-identity-handoff',
      token: isPlausibleToken(t) ? t : null,
    };
  }
  // identity-handoff-source:END

  if (location.origin !== sourceOrigin || window.parent === window) return;

  window.addEventListener('message', function (ev) {
    var fromParent = ev.source === window.parent;
    var reply = handoffReply(
      ev.data,
      ev.origin,
      fromParent,
      allowedOrigins,
      function () {
        try {
          return localStorage.getItem(TOKEN_KEY);
        } catch (e) {
          return null;
        }
      },
    );
    if (reply) window.parent.postMessage(reply, ev.origin);
  });
}
