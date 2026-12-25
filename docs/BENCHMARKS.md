# Benchmarks

Every number here comes from a raw file in `bench-results/2026-12-25/`, produced by the
command shown. Machine: Apple M5, 10 cores, 16 GiB, macOS (Darwin 27.2.0),
commit `3028c1c`, 2026-12-25. Docker Desktop and an editor were open; the load
average is in `machine.txt`.

## Throughput and latency

`bash scripts/bench.sh bench-results/2026-12-25`: 32 connections, 64-byte values, 10,000
keys, closed loop, three runs of 10 s after a 2 s warm-up. Clients talk to the
leader. Latency is from the median run.

| Setup | Command | Pipeline | Requests/s (median) | Range over runs | p50 | p99 | p99.9 |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 node, fsync off | SET | 1 | 162,134 | 158,433 to 167,931 | 0.19 ms | 0.33 ms | 0.42 ms |
| 1 node, fsync off | SET | 16 | 1,110,066 | 1,092,842 to 1,128,641 | 0.44 ms | 0.76 ms | 1.57 ms |
| 1 node, fsync off | GET | 1 | 166,171 | 103,240 to 168,173 | 0.19 ms | 0.32 ms | 0.39 ms |
| 1 node, fsync off | GET | 16 | 1,916,647 | 1,523,065 to 2,111,544 | 0.25 ms | 0.58 ms | 1.10 ms |
| 1 node, fsync on | SET | 1 | 4,498 | 4,025 to 5,460 | 7.02 ms | 11.00 ms | 17.04 ms |
| 1 node, fsync on | SET | 16 | 86,721 | 85,948 to 88,261 | 5.39 ms | 13.77 ms | 28.70 ms |
| 1 node, fsync on | GET | 1 | 150,114 | 135,505 to 163,007 | 0.20 ms | 0.40 ms | 0.73 ms |
| 1 node, fsync on | GET | 16 | 1,805,059 | 1,699,803 to 1,962,141 | 0.26 ms | 0.59 ms | 1.70 ms |
| 3 nodes, fsync on | SET | 1 | 1,056 | 1,034 to 1,102 | 30.00 ms | 47.12 ms | 51.51 ms |
| 3 nodes, fsync on | SET | 16 | 17,349 | 16,547 to 18,572 | 28.61 ms | 48.20 ms | 74.38 ms |
| 3 nodes, fsync on | GET | 1 | 91,130 | 69,353 to 94,697 | 0.33 ms | 0.73 ms | 2.32 ms |
| 3 nodes, fsync on | GET | 16 | 1,028,747 | 1,025,995 to 1,068,131 | 0.46 ms | 1.21 ms | 3.13 ms |

All nodes, the load generator and the disk share one laptop, so the three-node
numbers are not what three machines would give. With fsync on, macOS uses
`F_FULLFSYNC`, which waits for the drive itself; that sets the speed of `SET`.
The leader and then a follower sync one after the other, and here all three
nodes queue for the same disk.

Closed loop means a slow reply also delays the next request, so latencies
understate what independent users would see. No request failed in any run.

## Leader failover

`cargo test --release -p ferrokv-server --test failover -- --ignored --nocapture`:
three processes with default timeouts, the leader killed 20 times, measured from
the kill to the next successful write. **Median 709 ms, minimum 529 ms, maximum
962 ms** (`failover.txt`).

## Write-ahead log

`cargo bench -p ferrokv-storage --bench wal_append --locked`: one append of N
entries of 100 bytes, sync included (`wal_append.txt`).

| Entries per sync | Time per batch (estimate, 95% interval) | Entries per second |
|---:|---:|---:|
| 1 | 3.2017 ms (2.9705 ms to 3.5334 ms) | 312.34 elem/s |
| 16 | 3.0957 ms (2.8682 ms to 3.4435 ms) | 5.1685 Kelem/s |
| 256 | 3.5532 ms (3.4321 ms to 3.6500 ms) | 72.048 Kelem/s |
| 1024 | 3.7767 ms (3.7121 ms to 3.8426 ms) | 271.14 Kelem/s |

A batch of 1,024 entries costs about as much as a single one, which is why the
server puts every write that is waiting into one sync.

## Parser and checker

Raw criterion output: `resp.txt` (RESP parse and encode) and `checker.txt`
(linearizability checker on fixed histories).

## Not measured

Redis on the same machine, separate machines, Linux, Windows, large values.
