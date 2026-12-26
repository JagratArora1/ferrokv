# Chaos harness and dashboard

What the runs show, which planted bugs they catch and what they cannot tell:
[ANALYSIS.md](ANALYSIS.md).

Both start real `ferrokv-server` processes on localhost and route every
directed peer link through a TCP proxy, so links can be cut or slowed without
Docker or iptables. They only ever kill processes they started.

## Chaos runs

```bash
cargo build --release -p ferrokv-server -p ferrokv-chaos
target/release/ferrokv-chaos --nodes 5 --duration 300 --seed 1
```

Ten clients run `GET`, `SET`, `DEL` and `INCR` while a seeded schedule kills
the leader, a minority or every node, partitions the cluster, cuts single
directions and delays nodes. Nodes take a snapshot
every 50 kB of log (`--snapshot-bytes`), so compaction and snapshot installs
happen under faults too. Afterwards every key is read back and the recorded
history is checked for linearizability.

| Exit code | Meaning |
|---|---|
| 0 | linearizable, no node exited by itself, nodes agree at the end |
| 1 | a violation, a crash or disagreement |
| 2 | undecided: the checker gave up (never counted as a pass) |
| 3 | the harness itself failed |

Each run writes `chaos-runs/<timestamp>/`: `report.md`, `report.json`,
`history.jsonl`, node logs and data. A seed repeats the fault schedule, not the
exact run: the operating system schedules the processes. For exact replay use
the simulator.

With `--follower-reads` followers serve reads themselves. With
`--peer-secret-file FILE` the nodes authenticate each other
(ARCHITECTURE §11). Links are cut per direction, but the nodes' handshake needs
both, so a connection that breaks during a one-way cut stays down until the
link is repaired.

## Dashboard

```bash
cargo build --release -p ferrokv-server -p ferrokv-dashboard
target/release/ferrokv-dashboard --nodes 5     # http://127.0.0.1:7400
```

Shows each node's role, term and commit index live, with buttons to kill,
restart, partition and heal. It binds to loopback only, checks `Host` and
`Origin`, and requires the `x-ferrokv-dashboard` header on every request that
changes something. Node data stays in `data-dashboard/`; delete it to start
empty.

## Recorded runs

| Date | Machine | Nodes | Fault phase | Seed | Operations | Unknown outcomes | Verdict |
|---|---|---|---|---|---|---|---|
| 2026-12-25 | macOS, arm64, 10 cores, 16 GB | 5 | 300 s | 1 | 39,770 | 414 | linearizable (no snapshots: 64 MiB threshold) |
| 2026-12-25 | same | 5 | 60 s | 31 | 7,165 | 77 | linearizable, 16 snapshots taken |
| 2026-12-25 | same | 5 | 60 s | 32 | 6,735 | 95 | linearizable, 15 snapshots taken |
| 2026-12-25 | same | 5 | 60 s | 33 (`--snapshot-bytes 5000`) | 6,266 | 102 | linearizable, 140 snapshots taken |
| 2026-12-26 | same | 5 | 300 s | 2 | 48,741 | 451 | linearizable, snapshots every 50 kB of log, nodes agreed at the end |
| 2026-12-26 | same | 5 | 60 s | 41 (peer secret) | 7,728 | 122 | linearizable, nodes agreed at the end |
| 2026-12-26 | same | 5 | 60 s | 42 (peer secret) | 8,647 | 78 | linearizable, nodes agreed at the end |
| 2026-12-26 | same | 5 | 60 s | 43 (peer secret) | 8,197 | 96 | linearizable, nodes agreed at the end |
| 2026-12-26 | same | 5 | 60 s | 51 (peer secret, follower reads) | 7,461 | 81 | linearizable, nodes agreed at the end |
| 2026-12-26 | same | 5 | 60 s | 52 (peer secret, follower reads) | 7,589 | 64 | linearizable, nodes agreed at the end |
| 2026-12-26 | same | 5 | 60 s | 53 (peer secret, follower reads) | 6,918 | 84 | linearizable, nodes agreed at the end |
| 2026-12-26 | same | 5 | 300 s | 3 (peer secret, follower reads) | 41,893 | 432 | linearizable, 114 snapshots taken, nodes agreed at the end |
| 2026-12-26 | same | 5 | 60 s | 61 (`--clients 40 --registers 10 --counters 6`) | 18,127 | 389 | linearizable |
| 2026-12-26 | same | 5 | 60 s | 62 (same options) | 17,401 | 367 | linearizable |

The 60 s runs of each day shared the machine with each other. The 300 s run of 2026-12-26
shared it with builds and a browser. Nothing was run on Windows (D-035).
