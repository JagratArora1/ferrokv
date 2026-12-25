# Chaos harness and dashboard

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
directions and delays nodes. Afterwards every key is read back and the recorded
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
| 2026-12-25 | macOS, arm64, 10 cores, 16 GB | 5 | 300 s | 1 | 39,770 | 414 | linearizable |

Still to run: the same command on Windows (PLAN M9 acceptance).
