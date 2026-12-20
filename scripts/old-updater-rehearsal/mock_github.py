#!/usr/bin/env python3
"""Local stand-in for the three GitHub endpoints a released freenet updater reads.

Used only by .github/workflows/old-updater-rehearsal.yml. The workflow points
github.com, api.github.com and the release-asset hosts at 127.0.0.1 / ::1 with
the hosts file, trusts a throwaway CA in the OS store, and runs this server
with a leaf certificate from that CA. Released binaries from 0.2.172 on add the
OS trust store to their update client (crates/core/src/util/os_trust.rs), so
their real, unmodified updater code then talks to this server instead of
GitHub. Nothing here signs anything: the files served are the target release's
own production-signed assets, downloaded beforehand, so the old binary's
signature checks run against the real keys exactly as in the field.

Endpoints (everything else is a logged 404):
  GET /freenet/freenet-core/releases/latest
        302 to /freenet/freenet-core/releases/tag/<tag>  (the node's detection
        probe reads the tag from Location and never follows it)
  GET /freenet/freenet-core/releases/tag/<tag>
        200, a tiny HTML page, for a client that does follow
  GET /repos/freenet/freenet-core/releases/tags/<tag>
  GET /repos/freenet/freenet-core/releases/latest
        200, release JSON: tag_name + assets[name, browser_download_url, size]
  GET /freenet/freenet-core/releases/download/<tag>/<name>
        200, the file from --assets-dir, or 404 if it was not downloaded

Each request is appended as one JSON line to --request-log, which the
workflow reads to prove the update really went through this server.

Python standard library only, so it runs unchanged on the ubuntu, macOS and
Windows runners.
"""

import argparse
import json
import os
import socket
import ssl
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote, unquote, urlsplit

REPO = "freenet/freenet-core"


def build_handler(tag, assets_dir, asset_names, log_path, log_lock):
    download_prefix = f"/{REPO}/releases/download/{tag}/"

    def release_json():
        assets = []
        for name in asset_names:
            path = os.path.join(assets_dir, name)
            assets.append(
                {
                    "name": name,
                    "browser_download_url": f"https://github.com{download_prefix}{quote(name)}",
                    "size": os.path.getsize(path) if os.path.isfile(path) else 0,
                }
            )
        return {
            "tag_name": tag,
            "name": tag,
            "draft": False,
            "prerelease": False,
            "assets": assets,
        }

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "old-updater-rehearsal-mock"

        def log_message(self, fmt, *args):  # quiet the default stderr log
            pass

        def _record(self, status, nbytes):
            entry = {
                "t": round(time.time(), 3),
                "host": self.headers.get("Host", ""),
                "method": self.command,
                "path": self.path,
                "status": status,
                "bytes": nbytes,
                "ua": self.headers.get("User-Agent", ""),
            }
            with log_lock:
                with open(log_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(entry) + "\n")

        def _send(self, status, body=b"", ctype="text/plain", headers=None):
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
            self._record(status, len(body))

        def _send_file(self, path):
            size = os.path.getsize(path)
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(size))
            self.end_headers()
            sent = 0
            if self.command != "HEAD":
                with open(path, "rb") as f:
                    while True:
                        chunk = f.read(1 << 20)
                        if not chunk:
                            break
                        self.wfile.write(chunk)
                        sent += len(chunk)
            self._record(200, sent)

        def do_HEAD(self):
            self.do_GET()

        def do_GET(self):
            path = urlsplit(self.path).path
            if path in (f"/{REPO}/releases/latest", f"/{REPO}/releases/latest/"):
                loc = f"https://github.com/{REPO}/releases/tag/{tag}"
                self._send(302, b"", headers={"Location": loc})
            elif path == f"/{REPO}/releases/tag/{tag}":
                self._send(200, f"<html><body>{tag}</body></html>".encode(), "text/html")
            elif path in (
                f"/repos/{REPO}/releases/tags/{tag}",
                f"/repos/{REPO}/releases/latest",
            ):
                body = json.dumps(release_json()).encode()
                self._send(200, body, "application/json")
            elif path.startswith(download_prefix):
                name = unquote(path[len(download_prefix):])
                local = os.path.join(assets_dir, name)
                if name in asset_names and "/" not in name and os.path.isfile(local):
                    self._send_file(local)
                else:
                    self._send(404, b"not downloaded for this rehearsal\n")
            else:
                self._send(404, b"not mocked\n")

    return Handler


class DualStackServer(ThreadingHTTPServer):
    daemon_threads = True
    tls_ctx = None

    def finish_request(self, request, client_address):
        # Handshake here, in the per-connection thread: wrapping the listening
        # socket instead handshakes inside accept(), so one stalled client
        # would block every other connection.
        request.settimeout(30)
        try:
            tls = self.tls_ctx.wrap_socket(request, server_side=True)
        except (ssl.SSLError, OSError) as e:
            print(f"mock: TLS handshake from {client_address} failed: {e}", file=sys.stderr)
            return
        try:
            super().finish_request(tls, client_address)
        finally:
            try:
                tls.close()
            except OSError:
                pass


def serve(family, addr, port, handler, ctx, ready):
    class Server(DualStackServer):
        address_family = family
        tls_ctx = ctx

    try:
        httpd = Server((addr, port), handler)
    except OSError as e:
        print(f"mock: could not bind [{addr}]:{port}: {e}", file=sys.stderr)
        ready.append(("fail", addr))
        return
    ready.append(("ok", addr))
    httpd.serve_forever()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True)
    ap.add_argument("--assets-dir", required=True)
    ap.add_argument("--asset-names", required=True, help="file with one asset name per line")
    ap.add_argument("--cert", required=True)
    ap.add_argument("--key", required=True)
    ap.add_argument("--request-log", required=True)
    ap.add_argument("--ready-file", required=True)
    ap.add_argument("--port", type=int, default=443)
    args = ap.parse_args()

    with open(args.asset_names, encoding="utf-8") as f:
        names = [line.strip() for line in f if line.strip()]

    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(args.cert, args.key)

    handler = build_handler(args.tag, args.assets_dir, names, args.request_log, threading.Lock())
    ready = []
    targets = [(socket.AF_INET, "127.0.0.1")]
    if socket.has_ipv6:
        targets.append((socket.AF_INET6, "::1"))
    for family, addr in targets:
        threading.Thread(
            target=serve, args=(family, addr, args.port, handler, ctx, ready), daemon=True
        ).start()
    deadline = time.time() + 10
    while len(ready) < len(targets) and time.time() < deadline:
        time.sleep(0.1)
    if not any(state == "ok" and addr == "127.0.0.1" for state, addr in ready):
        print("mock: IPv4 listener did not start", file=sys.stderr)
        sys.exit(1)
    with open(args.ready_file, "w", encoding="utf-8") as f:
        f.write(json.dumps(ready))
    print(f"mock: serving {args.tag} on {ready}", flush=True)
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
