// Domain verification page (/v1/hosted/domains). Calls the JSON check
// endpoint and renders each check as a pass/fail line with the DNS record to
// add. Every value from the network or the input is rendered with
// textContent; nothing is parsed as HTML.
(function () {
  'use strict';

  // domains:BEGIN — pure; extracted verbatim and unit-tested by
  // domains_page.test.mjs. Keep it pure (params/locals only).
  var CONTRACT_PLACEHOLDER = 'YOUR_CONTRACT_ID';

  // Accept a pasted URL: drop the scheme, any path, query or fragment, and
  // surrounding whitespace. The server validates what is left.
  function domainFromInput(raw) {
    var s = String(raw || '').trim();
    s = s.replace(/^[a-z][a-z0-9+.-]*:\/\//i, '');
    s = s.replace(/[/?#].*$/, '');
    return s;
  }

  function txtRecord(d, contract) {
    return {
      type: 'TXT',
      name: d.txt_name,
      value: 'contract=' + (contract || CONTRACT_PLACEHOLDER),
    };
  }

  // Turn a diagnosis from /check into display lines. Each line is
  // { state: 'pass'|'fail'|'warn'|'skip', title, detail, fix, records }.
  function describeChecks(d, fallbackTarget) {
    var target =
      (d.target_hosts && d.target_hosts[0]) || fallbackTarget || 'the target';
    var lines = [];
    var host = d.hostname || d.domain;

    if (!d.hostname_valid) {
      lines.push({
        state: 'fail',
        title: 'Domain name',
        detail: d.hostname_error || 'not a valid domain name',
        fix: 'Enter a domain name such as www.example.com.',
        records: [],
      });
      return { lines: lines, verified: false, retry: false, host: host };
    }

    var txt = {
      title: 'Contract record (' + d.txt_name + ')',
      detail: '',
      fix: '',
      records: [],
    };
    var found = (d.txt_records || []).join(' | ');
    switch (d.txt_status) {
      case 'ok':
        txt.state = 'pass';
        txt.detail = 'Names contract ' + d.contract + '.';
        break;
      case 'missing':
        txt.state = 'fail';
        txt.detail = 'There is no TXT record at ' + d.txt_name + '.';
        txt.fix =
          'Add this TXT record. Replace ' +
          CONTRACT_PLACEHOLDER +
          ' with the id of the contract to serve: the part after /v1/contract/web/ in its address.';
        txt.records = [txtRecord(d, null)];
        break;
      case 'no_contract':
        txt.state = 'fail';
        txt.detail =
          'TXT records were found, but none contains contract=. Found: ' +
          found;
        txt.fix = 'Add this TXT record (keep any others you need):';
        txt.records = [txtRecord(d, null)];
        break;
      case 'invalid':
        txt.state = 'fail';
        txt.detail =
          (d.txt_error || 'invalid contract id') + '. Found: ' + found;
        txt.fix =
          'Correct the record so the value is contract= followed by the full contract id:';
        txt.records = [txtRecord(d, null)];
        break;
      case 'ambiguous':
        txt.state = 'fail';
        txt.detail =
          'The records name more than one contract: ' +
          (d.ambiguous_contracts || []).join(', ') +
          '.';
        txt.fix =
          'Keep exactly one contract= record at ' +
          d.txt_name +
          ' and remove the others.';
        break;
      case 'lookup_failed':
        txt.state = 'warn';
        txt.detail = 'DNS did not answer for ' + d.txt_name + '.';
        txt.fix = 'Try again in a few seconds.';
        break;
      default:
        txt.state = 'skip';
        txt.detail = 'Not checked.';
    }
    lines.push(txt);

    var pts = {
      title: 'Points at ' + target,
      detail: '',
      fix: '',
      records: [],
    };
    var apexNote =
      'For a bare domain such as example.com, where CNAME is not allowed, use your provider’s ALIAS, ANAME or CNAME-flattening record' +
      ((d.target_addresses || []).length
        ? ', or A/AAAA records for ' + d.target_addresses.join(', ')
        : '') +
      '.';
    switch (d.points_status) {
      case 'ok':
        pts.state = 'pass';
        pts.detail = host + ' reaches this service.';
        break;
      case 'no_addresses':
        pts.state = 'fail';
        pts.detail = host + ' has no address records.';
        pts.fix = 'Add this CNAME record. ' + apexNote;
        pts.records = [{ type: 'CNAME', name: host, value: target }];
        break;
      case 'elsewhere':
        pts.state = 'fail';
        pts.detail =
          host +
          ' resolves to ' +
          describeAddresses(d) +
          ', which is not this service.';
        pts.fix =
          'Replace its A/AAAA or CNAME records with this CNAME record. ' +
          apexNote;
        pts.records = [{ type: 'CNAME', name: host, value: target }];
        break;
      case 'lookup_failed':
        pts.state = 'warn';
        pts.detail = 'DNS did not answer for ' + host + '.';
        pts.fix = 'Try again in a few seconds.';
        break;
      case 'target_unavailable':
        pts.state = 'warn';
        pts.detail =
          'This service could not look up its own address (' +
          target +
          '). This is not a problem with your domain.';
        pts.fix = 'Try again later.';
        break;
      default:
        pts.state = 'skip';
        pts.detail = 'Not checked.';
    }
    lines.push(pts);

    return {
      lines: lines,
      verified: d.verified === true,
      retry: d.transient === true,
      host: host,
    };
  }

  // The check endpoint leaves out addresses that are not public unicast and
  // reports how many it left out.
  function describeAddresses(d) {
    var shown = (d.host_addresses || []).slice();
    var withheld = d.host_addresses_withheld || 0;
    if (withheld > 0) {
      shown.push(
        withheld === 1 ? 'a private address' : withheld + ' private addresses',
      );
    }
    return shown.length ? shown.join(', ') : 'other addresses';
  }

  // Ask the TLS front end for a certificate by visiting https://<host>/.
  // A no-cors fetch resolves for any HTTP response (the certificate works)
  // and rejects on a TLS or network failure (not ready yet). Retries with
  // backoff until `budgetMs` has passed.
  function activateWithRetry(url, deps) {
    var budget = deps.budgetMs || 60000;
    var start = deps.now();
    var delay = 1000;
    var attempts = 0;
    function attempt() {
      attempts++;
      if (deps.onAttempt) deps.onAttempt(attempts);
      return deps.fetch(url).then(
        function () {
          return { ok: true, attempts: attempts };
        },
        function () {
          if (deps.now() - start + delay > budget) {
            return { ok: false, attempts: attempts };
          }
          var wait = delay;
          delay = Math.min(delay * 2, 8000);
          return deps.sleep(wait).then(attempt);
        },
      );
    }
    return attempt();
  }
  // domains:END

  var form = document.getElementById('check-form');
  var input = document.getElementById('domain');
  var checkBtn = document.getElementById('check-btn');
  var statusEl = document.getElementById('status');
  var results = document.getElementById('results');
  var activate = document.getElementById('activate');
  var activateBtn = document.getElementById('activate-btn');
  var activateStatus = document.getElementById('activate-status');
  var openSite = document.getElementById('open-site');
  var openLink = document.getElementById('open-link');
  var fallbackTarget = document
    .querySelector('main')
    .getAttribute('data-target');
  var checkUrl = location.pathname.replace(/\/+$/, '') + '/check';
  var verifiedHost = null;

  var BADGE = { pass: 'Pass', fail: 'Fail', warn: 'Retry', skip: 'Skipped' };

  function el(tag, cls, text) {
    var e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text) e.textContent = text;
    return e;
  }

  function setStatus(node, text, kind) {
    node.textContent = text;
    node.className = 'status' + (kind ? ' ' + kind : '');
  }

  function render(view) {
    results.textContent = '';
    view.lines.forEach(function (line) {
      var li = el('li', 'result ' + line.state);
      var head = el('div', 'result-head');
      head.appendChild(el('span', 'badge', BADGE[line.state]));
      head.appendChild(el('span', 'result-title', line.title));
      li.appendChild(head);
      if (line.detail) li.appendChild(el('p', 'result-detail', line.detail));
      if (line.fix) li.appendChild(el('p', 'result-fix', line.fix));
      if (line.records.length) {
        var table = el('table', 'records');
        var hr = el('tr');
        ['Type', 'Name', 'Value'].forEach(function (h) {
          var th = el('th', null, h);
          th.scope = 'col';
          hr.appendChild(th);
        });
        table.appendChild(hr);
        line.records.forEach(function (r) {
          var tr = el('tr');
          tr.appendChild(el('td', 'fn-mono', r.type));
          tr.appendChild(el('td', 'fn-mono', r.name));
          tr.appendChild(el('td', 'fn-mono', r.value));
          table.appendChild(tr);
        });
        li.appendChild(table);
      }
      results.appendChild(li);
    });
  }

  function resetActivation() {
    verifiedHost = null;
    activate.hidden = true;
    openSite.hidden = true;
    activateBtn.disabled = false;
    setStatus(activateStatus, '');
  }

  form.addEventListener('submit', function (ev) {
    ev.preventDefault();
    var domain = domainFromInput(input.value);
    resetActivation();
    if (!domain) {
      setStatus(statusEl, 'Enter a domain name.', 'error');
      input.focus();
      return;
    }
    input.value = domain;
    checkBtn.disabled = true;
    results.textContent = '';
    setStatus(statusEl, 'Checking ' + domain + '…');
    fetch(checkUrl + '?domain=' + encodeURIComponent(domain), {
      cache: 'no-store',
      credentials: 'same-origin',
    })
      .then(function (r) {
        return r.json();
      })
      .then(function (d) {
        if (d.error) throw new Error(d.error);
        var view = describeChecks(d, fallbackTarget);
        render(view);
        if (view.verified) {
          setStatus(statusEl, 'All checks passed for ' + view.host + '.', 'ok');
          verifiedHost = view.host;
          activate.hidden = false;
        } else if (view.retry) {
          setStatus(
            statusEl,
            'Some checks could not be completed. Try again in a few seconds.',
          );
        } else {
          setStatus(
            statusEl,
            'Fix the items marked Fail, then check again. DNS changes can take a few minutes to appear.',
            'error',
          );
        }
      })
      .catch(function () {
        setStatus(statusEl, 'The check failed. Try again.', 'error');
      })
      .then(function () {
        checkBtn.disabled = false;
      });
  });

  activateBtn.addEventListener('click', function () {
    if (!verifiedHost) return;
    var url = 'https://' + verifiedHost + '/';
    activateBtn.disabled = true;
    openSite.hidden = true;
    activateWithRetry(url, {
      budgetMs: 60000,
      now: function () {
        return Date.now();
      },
      sleep: function (ms) {
        return new Promise(function (res) {
          setTimeout(res, ms);
        });
      },
      fetch: function (u) {
        var ctl = new AbortController();
        var t = setTimeout(function () {
          ctl.abort();
        }, 15000);
        return fetch(u, {
          mode: 'no-cors',
          cache: 'no-store',
          credentials: 'omit',
          referrerPolicy: 'no-referrer',
          signal: ctl.signal,
        }).then(
          function (r) {
            clearTimeout(t);
            return r;
          },
          function (e) {
            clearTimeout(t);
            throw e;
          },
        );
      },
      onAttempt: function (n) {
        setStatus(
          activateStatus,
          n === 1
            ? 'Requesting a certificate…'
            : 'Waiting for the certificate (attempt ' + n + ')…',
        );
      },
    }).then(function (res) {
      activateBtn.disabled = false;
      openLink.href = url;
      openLink.textContent = 'Open ' + url;
      openSite.hidden = false;
      if (res.ok) {
        setStatus(
          activateStatus,
          'HTTPS is active for ' + verifiedHost + '.',
          'ok',
        );
      } else {
        setStatus(
          activateStatus,
          'The certificate is not ready yet. It may still be issuing; try again in a minute.',
          'error',
        );
      }
    });
  });
})();
