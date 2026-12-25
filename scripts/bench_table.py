#!/usr/bin/env python3
"""Prints a Markdown table for the raw results of scripts/bench.sh.

Usage: python scripts/bench_table.py bench-results/<date>

Every number comes from the JSON files: the median run by throughput, with the
lowest and highest throughput of all runs. Fails if any run had failed requests,
so that a broken run cannot end up in a table unnoticed. Standard library only.
"""

from __future__ import annotations

import json
import pathlib
import re
import sys

NAME = re.compile(r"(?P<setup>.+)-(?P<op>set|get)-p(?P<depth>\d+)-run\d+\.json$")
SETUPS = {
    "1node-nofsync": "1 node, fsync off",
    "1node-fsync": "1 node, fsync on",
    "3node-fsync": "3 nodes, fsync on",
}


def main() -> int:
    directory = pathlib.Path(sys.argv[1])
    groups: dict[tuple[str, str, int], list[dict]] = {}
    failed = []
    for path in sorted(directory.glob("*.json")):
        match = NAME.match(path.name)
        if not match:
            continue
        run = json.loads(path.read_text(encoding="utf-8"))
        if run["failed_requests"] or run["errors"]["connect_failures"]:
            failed.append(path.name)
        key = (match["setup"], match["op"], int(match["depth"]))
        groups.setdefault(key, []).append(run)
    if not groups:
        print(f"no results in {directory}", file=sys.stderr)
        return 1

    print("| Setup | Command | Pipeline | Requests/s (median) | Range over runs | p50 | p99 | p99.9 |")
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    order = list(SETUPS)
    for setup, op, depth in sorted(groups, key=lambda k: (order.index(k[0]), k[1] != "set", k[2])):
        runs = sorted(groups[setup, op, depth], key=lambda r: r["throughput_per_sec"])
        median = runs[len(runs) // 2]
        low, high = runs[0]["throughput_per_sec"], runs[-1]["throughput_per_sec"]
        latency = median["latency_us"]["all"]
        cells = [f"{latency[p] / 1000:.2f} ms" for p in ("p50", "p99", "p999")]
        print(
            f"| {SETUPS[setup]} | {op.upper()} | {depth} | {median['throughput_per_sec']:,.0f} "
            f"| {low:,.0f} to {high:,.0f} | {' | '.join(cells)} |"
        )
    if failed:
        print(f"\nruns with failed requests: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
