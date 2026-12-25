#!/usr/bin/env python3
"""Supply-chain gate: every crates.io package in Cargo.lock must have been
published at least N days (default 14) before the cutoff date.

Publish times come from the crates.io sparse index (`pubtime` field), which is
a CDN and needs no API rate limiting. Index entries written before crates.io
started recording `pubtime` have no such field; those versions are looked up
through the crates.io API instead (1 request per second, per its crawler
policy).

Usage:
    python scripts/check_crate_ages.py                  # cutoff = today - 14 days
    python scripts/check_crate_ages.py --cutoff 2026-11-09
    python scripts/check_crate_ages.py --days 14 --lockfile Cargo.lock

Exit code 0 if every package is old enough, 1 otherwise. Standard library only.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import json
import pathlib
import sys
import time
import tomllib
import urllib.error
import urllib.request

USER_AGENT = "ferrokv-supply-chain-check/1.0"
ATTEMPTS = 4  # tries per request; network errors must not fail the gate
INDEX_WORKERS = 8  # the sparse index is a CDN, made for concurrent requests
REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"


def index_path(name: str) -> str:
    n = name.lower()
    if len(n) <= 2:
        return f"{len(n)}/{n}"
    if len(n) == 3:
        return f"3/{n[0]}/{n}"
    return f"{n[0:2]}/{n[2:4]}/{n}"


def get(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    for attempt in range(ATTEMPTS):
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.read()
        except urllib.error.HTTPError as err:
            # A 4xx answer will not change; 429 and 5xx may.
            if err.code != 429 and err.code < 500 or attempt == ATTEMPTS - 1:
                raise
        except OSError:  # timeouts, resets, DNS
            if attempt == ATTEMPTS - 1:
                raise
        time.sleep(2**attempt)
    raise AssertionError("unreachable: the last attempt returns or raises")


def index_pubtimes(name: str) -> dict[str, str | None]:
    raw = get(f"https://index.crates.io/{index_path(name)}").decode()
    out: dict[str, str | None] = {}
    for line in raw.splitlines():
        if line.strip():
            entry = json.loads(line)
            out[entry["vers"]] = entry.get("pubtime")
    return out


def api_created_at(name: str, version: str) -> str:
    data = json.loads(get(f"https://crates.io/api/v1/crates/{name}/{version}"))
    time.sleep(1.0)
    return data["version"]["created_at"]


def parse_time(value: str) -> dt.datetime:
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--lockfile", default="Cargo.lock")
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--cutoff", help="YYYY-MM-DD; overrides --days")
    args = parser.parse_args()

    if args.cutoff:
        cutoff = dt.datetime.fromisoformat(args.cutoff).replace(tzinfo=dt.timezone.utc)
        cutoff += dt.timedelta(days=1)  # the whole cutoff day is allowed
    else:
        cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=args.days)

    lock = tomllib.loads(pathlib.Path(args.lockfile).read_text(encoding="utf-8"))
    packages = [p for p in lock.get("package", []) if p.get("source") == REGISTRY]

    names = sorted({p["name"] for p in packages})
    with concurrent.futures.ThreadPoolExecutor(INDEX_WORKERS) as pool:
        pubtimes = dict(zip(names, pool.map(index_pubtimes, names)))

    too_new: list[str] = []
    for pkg in sorted(packages, key=lambda p: (p["name"], p["version"])):
        name, version = pkg["name"], pkg["version"]
        published = pubtimes[name].get(version)
        if published is None:
            published = api_created_at(name, version)
        if parse_time(published) >= cutoff:
            too_new.append(f"{name} {version} (published {published})")

    print(
        f"checked {len(packages)} crates.io packages; "
        f"each must be published before {cutoff:%Y-%m-%d %H:%M} UTC"
    )
    if too_new:
        print("too new:")
        for line in too_new:
            print(f"  {line}")
        return 1
    print("ok: every package is old enough")
    return 0


if __name__ == "__main__":
    sys.exit(main())
