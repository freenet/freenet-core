(function () {
  'use strict';
  // Standard `navigator.geolocation` for apps in the sandboxed app frame.
  //
  // The app frame has an opaque origin (the shell withholds
  // allow-same-origin), and browsers refuse geolocation to an opaque origin
  // before any prompt is shown. Adding `geolocation` to the iframe's allow=
  // list does not change that (#5254 measured the same thing for the
  // microphone). So this shim replaces getCurrentPosition / watchPosition /
  // clearWatch with requests to the shell over postMessage. The shell runs on
  // the node's real origin, asks the user per app, and calls the real API.
  // An app that uses the standard API works unchanged.
  //
  // Nothing here is a security boundary: any script in this frame can post
  // the same messages. The shell decides what this frame gets (see the
  // geo-broker section of shell_bridge.js).
  //
  // Delete this when app documents get real per-app origins (#5254): the
  // browser's own per-origin permission would then be per app.
  //
  // Only the app frame itself has the shell as its parent. In a page loaded
  // top-level, or in a frame nested inside the app, there is no shell to
  // answer, so the native API is left alone there.
  if (window.parent === window || window.parent !== window.top) return;
  var proto =
    typeof Geolocation !== 'undefined' && Geolocation.prototype
      ? Geolocation.prototype
      : null;

  // Identifies this document to the shell. The shell stops every watch of a
  // previous document as soon as a new one says hello, and never sends a
  // position to a document other than the latest one.
  var doc = '';
  try {
    var bytes = new Uint8Array(12);
    crypto.getRandomValues(bytes);
    for (var i = 0; i < bytes.length; i++) {
      doc += ('0' + bytes[i].toString(16)).slice(-2);
    }
  } catch (e) {
    doc = String(Math.random()).slice(2) + String(Date.now());
  }

  // The shell is served from the same host as this document; a page on any
  // other site that frames this one directly must not answer for it, nor
  // receive its requests.
  var shellOrigin = '';
  try {
    shellOrigin = new URL(location.href).origin;
  } catch (e) {}
  if (!shellOrigin || shellOrigin === 'null') return;

  var nextId = 0;
  // id -> { success, error, once }
  var pending = new Map();

  function post(msg) {
    msg.__freenet_geo__ = true;
    msg.doc = doc;
    try {
      window.parent.postMessage(msg, shellOrigin);
    } catch (e) {}
  }

  function cleanOptions(options) {
    var out = {};
    if (!options || typeof options !== 'object') return out;
    if (options.enableHighAccuracy === true) out.enableHighAccuracy = true;
    if (typeof options.timeout === 'number' && options.timeout >= 0) {
      out.timeout = options.timeout;
    }
    if (typeof options.maximumAge === 'number' && options.maximumAge >= 0) {
      out.maximumAge = options.maximumAge;
    }
    return out;
  }

  var DEFAULT_MESSAGES = {
    1: 'User denied Geolocation',
    2: 'Position unavailable',
    3: 'Timeout expired',
  };
  function makeError(code, message) {
    return {
      code: code,
      message:
        typeof message === 'string' && message
          ? message
          : DEFAULT_MESSAGES[code] || '',
      PERMISSION_DENIED: 1,
      POSITION_UNAVAILABLE: 2,
      TIMEOUT: 3,
    };
  }

  function makePosition(p) {
    var c = (p && p.coords) || {};
    function num(v) {
      return typeof v === 'number' ? v : null;
    }
    var coords = {
      latitude: num(c.latitude),
      longitude: num(c.longitude),
      accuracy: num(c.accuracy),
      altitude: num(c.altitude),
      altitudeAccuracy: num(c.altitudeAccuracy),
      heading: num(c.heading),
      speed: num(c.speed),
    };
    coords.toJSON = function () {
      return {
        latitude: coords.latitude,
        longitude: coords.longitude,
        accuracy: coords.accuracy,
        altitude: coords.altitude,
        altitudeAccuracy: coords.altitudeAccuracy,
        heading: coords.heading,
        speed: coords.speed,
      };
    };
    var position = {
      coords: coords,
      timestamp: typeof p.timestamp === 'number' ? p.timestamp : Date.now(),
    };
    position.toJSON = function () {
      return { coords: coords.toJSON(), timestamp: position.timestamp };
    };
    return position;
  }

  function request(type, success, error, options) {
    if (typeof success !== 'function') {
      throw new TypeError(
        "Failed to execute '" +
          (type === 'get' ? 'getCurrentPosition' : 'watchPosition') +
          "' on 'Geolocation': parameter 1 is not a function.",
      );
    }
    var id = ++nextId;
    pending.set(id, {
      success: success,
      error: typeof error === 'function' ? error : null,
      once: type === 'get',
    });
    post({ type: type, id: id, options: cleanOptions(options) });
    return id;
  }

  // id -> resolve, for navigator.permissions.query({name: 'geolocation'}).
  var permQueries = new Map();

  var shim = {
    getCurrentPosition: function (success, error, options) {
      request('get', success, error, options);
    },
    watchPosition: function (success, error, options) {
      return request('watch', success, error, options);
    },
    clearWatch: function (id) {
      if (typeof id !== 'number' || !pending.has(id)) return;
      pending.delete(id);
      post({ type: 'clear', id: id });
    },
  };

  var installed = false;
  if (proto) {
    try {
      proto.getCurrentPosition = shim.getCurrentPosition;
      proto.watchPosition = shim.watchPosition;
      proto.clearWatch = shim.clearWatch;
      installed = proto.getCurrentPosition === shim.getCurrentPosition;
    } catch (e) {}
  }
  if (!installed) {
    try {
      Object.defineProperty(navigator, 'geolocation', {
        configurable: true,
        enumerable: true,
        get: function () {
          return shim;
        },
      });
    } catch (e) {}
  }

  // Apps (map libraries among them) often check the permission before
  // asking, and turn location off if it reads 'denied', which is what the
  // browser reports for this opaque-origin frame. Answer the geolocation
  // query from the shell's decision: 'prompt', 'granted' or 'denied'.
  // Every other permission name goes to the browser unchanged.
  try {
    var perms = navigator.permissions;
    if (perms && typeof perms.query === 'function') {
      var nativeQuery = perms.query.bind(perms);
      var patchedQuery = function (descriptor) {
        if (!descriptor || descriptor.name !== 'geolocation') {
          return nativeQuery(descriptor);
        }
        return new Promise(function (resolve) {
          var id = ++nextId;
          permQueries.set(id, resolve);
          post({ type: 'perm', id: id });
        });
      };
      var permProto =
        typeof Permissions !== 'undefined' && Permissions.prototype
          ? Permissions.prototype
          : null;
      if (permProto) {
        permProto.query = patchedQuery;
      } else {
        perms.query = patchedQuery;
      }
    }
  } catch (e) {}

  // A snapshot: it does not fire `change` when the user later decides or
  // revokes. Query again to see the current state.
  function makeStatus(state) {
    return {
      name: 'geolocation',
      state: state,
      onchange: null,
      addEventListener: function () {},
      removeEventListener: function () {},
      dispatchEvent: function () {
        return false;
      },
    };
  }

  window.addEventListener('message', function (event) {
    if (event.source !== window.parent || event.origin !== shellOrigin) return;
    var msg = event.data;
    if (!msg || msg.__freenet_geo__ !== true || msg.doc !== doc) return;
    if (msg.kind === 'perm') {
      var resolve = permQueries.get(msg.id);
      if (!resolve) return;
      permQueries.delete(msg.id);
      var st = msg.state;
      resolve(makeStatus(st === 'granted' || st === 'denied' ? st : 'prompt'));
      return;
    }
    var entry = pending.get(msg.id);
    if (!entry) return;
    if (entry.once) pending.delete(msg.id);
    if (msg.kind === 'position') {
      entry.success(makePosition(msg.position || {}));
    } else if (msg.kind === 'error') {
      // A watch the shell ended (denied, revoked, over a limit) is over.
      if (msg.final === true) pending.delete(msg.id);
      var err = msg.error || {};
      if (entry.error) {
        entry.error(
          makeError(typeof err.code === 'number' ? err.code : 2, err.message),
        );
      }
    }
  });

  // Tell the shell which document is in the frame now, and when it leaves.
  post({ type: 'hello' });
  window.addEventListener('pagehide', function () {
    post({ type: 'bye' });
  });
  // Restored from the back-forward cache: the shell stopped this document's
  // watches on `bye`, so end them here too and announce the document again.
  window.addEventListener('pageshow', function (e) {
    if (!e || !e.persisted) return;
    pending.forEach(function (entry, id) {
      if (entry.error) {
        entry.error(
          makeError(
            2,
            entry.once ? 'Position unavailable' : 'Location watch ended',
          ),
        );
      }
      pending.delete(id);
    });
    post({ type: 'hello' });
    // Queries asked before the page was cached may have lost their answer.
    permQueries.forEach(function (resolve, id) {
      post({ type: 'perm', id: id });
    });
  });
})();
