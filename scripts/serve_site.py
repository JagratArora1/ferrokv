#!/usr/bin/env python3
"""Serves site/ on localhost with the headers of site/vercel.json.

`python -m http.server` sends no Content-Security-Policy, so a page that works
there can still fail once deployed. This applies the header rules and the
clean URLs (/sim for sim/index.html) that vercel.json asks for.

Usage:
    python scripts/serve_site.py [--port 8000]

For /sim, run scripts/build_sim_site.sh first. Standard library only.
"""

from __future__ import annotations

import argparse
import functools
import json
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

from check_site import SITE, VERCEL_JSON, headers_for


class Handler(SimpleHTTPRequestHandler):
    extensions_map = {
        **SimpleHTTPRequestHandler.extensions_map,
        ".js": "text/javascript",
        ".wasm": "application/wasm",
    }

    def _route(self) -> None:
        path, _, query = self.path.partition("?")
        self.requested = path
        local = SITE / path.lstrip("/")
        if path != "/" and (local / "index.html").is_file():
            path = path.rstrip("/") + "/index.html"
        elif not local.exists() and local.with_suffix(".html").is_file():
            path += ".html"
        self.path = path + ("?" + query if query else "")

    def do_GET(self) -> None:
        self._route()
        super().do_GET()

    def do_HEAD(self) -> None:
        self._route()
        super().do_HEAD()

    def end_headers(self) -> None:
        config = json.loads(VERCEL_JSON.read_text(encoding="utf-8"))
        for key, value in headers_for(config, getattr(self, "requested", "/")):
            self.send_header(key, value)
        self.send_header("Cache-Control", "no-store")
        super().end_headers()


def main() -> None:
    parser = argparse.ArgumentParser(description="Preview site/ on localhost.")
    parser.add_argument("--port", type=int, default=8000)
    port = parser.parse_args().port
    handler = functools.partial(Handler, directory=str(SITE))
    with ThreadingHTTPServer(("127.0.0.1", port), handler) as server:
        print(f"http://127.0.0.1:{port}/ and http://127.0.0.1:{port}/sim (Ctrl+C stops)", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
