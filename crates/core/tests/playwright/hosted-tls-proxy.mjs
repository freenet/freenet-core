// A minimal same-host TLS-terminating reverse proxy for the hosted-mode
// Playwright run (crates/core/tests/playwright_shell.rs).
//
// A hosted node honours a user token only from a loopback source carrying
// `X-Forwarded-Proto: https`, and the shell mints and sends the token only
// from a page served over https. This proxy provides both: it serves https
// with the test certificate in crates/core/tests/data/tls_native_roots/ and
// forwards every request, including WebSocket upgrades, to the node over
// loopback with `X-Forwarded-Proto: https`. The browser's Host and Origin are
// passed through unchanged, as a real proxy such as Caddy does.
//
// Usage: node hosted-tls-proxy.mjs <node-port> [--connect-proxy]
//          [--custom-site-except <host>]
// Prints `LISTENING <port>` on stdout once it accepts connections.
//
// For the custom-domain pass (playwright_shell.rs,
// custom_domain_clean_urls_via_playwright):
//   --connect-proxy  also run a plain HTTP proxy that accepts only
//                    `CONNECT <any host>:443` and tunnels it to this TLS
//                    server, printing `PROXY <port>` before `LISTENING`. A
//                    browser pointed at it opens https://app.example.test/
//                    with no DNS and no port in the URL, so Host and Origin
//                    are what a real front end on port 443 receives, in
//                    every engine.
//   --custom-site-except <host>
//                    act like Caddy's custom-domain catch-all site: add
//                    `X-Freenet-Custom-Domain-Site: 1` to every request
//                    whose Host is not <host> (a site of the node's own).
//                    Repeatable, for a node with several own hosts.

import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';

const target = Number(process.argv[2]);
if (!Number.isInteger(target) || target <= 0) {
  console.error('usage: node hosted-tls-proxy.mjs <node-port> [options]');
  process.exit(2);
}
const flags = process.argv.slice(3);
const connectProxy = flags.includes('--connect-proxy');
const ownHosts = flags
  .map((f, i) => (f === '--custom-site-except' ? flags[i + 1] : null))
  .filter((h) => h)
  .map((h) => h.toLowerCase());

const CUSTOM_SITE = 'x-freenet-custom-domain-site';

// Whether a request with this Host header came in on the custom-domain site.
function fromCustomSite(host) {
  if (ownHosts.length === 0) return false;
  return !ownHosts.includes(String(host || '').replace(/:\d+$/, '').toLowerCase());
}

const here = dirname(fileURLToPath(import.meta.url));
const certDir = join(here, '..', 'data', 'tls_native_roots');

function derToPem(der, label) {
  const b64 = der.toString('base64').match(/.{1,64}/g).join('\n');
  return `-----BEGIN ${label}-----\n${b64}\n-----END ${label}-----\n`;
}

const cert = derToPem(readFileSync(join(certDir, 'leaf.der')), 'CERTIFICATE');
const key = derToPem(readFileSync(join(certDir, 'leaf.key.der')), 'PRIVATE KEY');

// Hop-by-hop headers are not forwarded on an ordinary request.
const HOP = new Set([
  'connection',
  'keep-alive',
  'proxy-connection',
  'transfer-encoding',
  'upgrade',
  'te',
  'trailer',
]);

function forwardedHeaders(headers) {
  const out = {};
  for (const [k, v] of Object.entries(headers)) {
    if (!HOP.has(k.toLowerCase()) && k.toLowerCase() !== CUSTOM_SITE) out[k] = v;
  }
  out['x-forwarded-proto'] = 'https';
  if (fromCustomSite(headers.host)) out[CUSTOM_SITE] = '1';
  return out;
}

const server = https.createServer({ cert, key }, (req, res) => {
  const upstream = http.request(
    {
      host: '127.0.0.1',
      port: target,
      method: req.method,
      path: req.url,
      headers: forwardedHeaders(req.headers),
    },
    (up) => {
      res.writeHead(up.statusCode || 502, up.headers);
      up.pipe(res);
    },
  );
  upstream.on('error', () => {
    if (!res.headersSent) res.writeHead(502);
    res.end();
  });
  req.pipe(upstream);
});

// WebSocket upgrades: replay the request line and headers to the node with
// `X-Forwarded-Proto: https` added, then splice the two sockets.
server.on('upgrade', (req, socket, head) => {
  const upstream = net.connect(target, '127.0.0.1', () => {
    const lines = [`${req.method} ${req.url} HTTP/1.1`];
    for (let i = 0; i < req.rawHeaders.length; i += 2) {
      const name = req.rawHeaders[i];
      const lower = name.toLowerCase();
      if (lower === 'x-forwarded-proto' || lower === CUSTOM_SITE) continue;
      lines.push(`${name}: ${req.rawHeaders[i + 1]}`);
    }
    lines.push('X-Forwarded-Proto: https');
    if (fromCustomSite(req.headers.host)) lines.push('X-Freenet-Custom-Domain-Site: 1');
    upstream.write(lines.join('\r\n') + '\r\n\r\n');
    if (head && head.length) upstream.write(head);
    upstream.pipe(socket);
    socket.pipe(upstream);
  });
  const close = () => {
    upstream.destroy();
    socket.destroy();
  };
  upstream.on('error', close);
  socket.on('error', close);
});

server.listen(0, '127.0.0.1', () => {
  const tlsPort = server.address().port;
  if (!connectProxy) {
    console.log(`LISTENING ${tlsPort}`);
    return;
  }
  // Only CONNECT to port 443 is tunnelled, and always to this TLS server:
  // the browser can reach nothing else through it.
  const proxy = http.createServer((_req, res) => {
    res.writeHead(405);
    res.end();
  });
  proxy.on('connect', (req, client, head) => {
    if (!/:443$/.test(req.url || '')) {
      client.end('HTTP/1.1 403 Forbidden\r\n\r\n');
      return;
    }
    const upstream = net.connect(tlsPort, '127.0.0.1', () => {
      client.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      if (head && head.length) upstream.write(head);
      upstream.pipe(client);
      client.pipe(upstream);
    });
    const close = () => {
      upstream.destroy();
      client.destroy();
    };
    upstream.on('error', close);
    client.on('error', close);
  });
  proxy.listen(0, '127.0.0.1', () => {
    console.log(`PROXY ${proxy.address().port}`);
    console.log(`LISTENING ${tlsPort}`);
  });
});
