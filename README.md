# ferrokv

**A Redis-compatible key-value store in Rust, replicated by a from-scratch Raft, and tested the hard way: deterministic simulation and a linearizability checker.**

Status: all milestones (M0 to M12) are complete. A portfolio project, not a
production database.

Live: <https://ferrokv.jagratarora.com>. The opening screen is this repository's Raft
code running in your browser: kill the leader and watch the others elect a new
one. The full simulator is at [/sim](https://ferrokv.jagratarora.com/sim). How it
was built and tested: [the write-up](https://www.jagratarora.com/blog/ferrokv-raft-from-scratch).

[![Demo video: ferrokv in three minutes](docs/images/demo-video.jpg)](https://www.jagratarora.com/videos/ferrokv-demo.mp4)

**[Watch the demo](https://www.jagratarora.com/videos/ferrokv-demo.mp4)** (3 minutes, narrated, with captions): real processes, a
killed leader, a chaos run, and a simulated run replayed to the same hash.

![The dashboard of a five-node cluster under steady writes. The leader is killed and another node takes over; the killed node restarts and catches up; the new leader is cut off from the others, which elect a third; then the links are healed.](docs/images/dashboard.gif)

*Five real `ferrokv-server` processes on one laptop, taking writes the whole
time: kill the leader, restart it, cut the new leader off, heal. Unedited, at
normal speed. Run it yourself: `target/release/ferrokv-dashboard --nodes 5`
after a release build (see [Getting started](#getting-started)).*

## The problem

Replicated databases promise that every client sees one consistent copy of the
data, even while nodes crash and the network drops, delays and reorders
messages. That promise is easy to state and hard to keep, and ordinary unit
tests rarely find the bugs that break it: those appear only under rare
interleavings of failures.

ferrokv is a small, real system built to keep that promise *and show the
evidence*:
- the consensus core is a pure state machine, so a seeded simulator can run
  thousands of failure scenarios against the production code and replay any
  failure exactly from its seed;
- every client history is checked for linearizability;
- real processes are killed and partitioned by a chaos harness;
- performance is measured and published with the raw data.

## Key features

| Feature | Status |
|---|---|
| RESP2 frame parser and encoder with size limits, property-tested | done (M0) |
| Redis commands: GET, SET (EX/PX/NX/XX/GET), DEL, EXISTS, INCR/DECR, MGET/MSET, EXPIRE/TTL, PING, plus `HELLO 3` (RESP3) | done (M1) |
| Raft from scratch: leader election with randomized timeouts, pre-vote and check-quorum | done (M2) |
| Log replication and commit, with the current-term commit rule | done (M3) |
| Write-ahead log with per-record CRC, `fsync`, torn-write recovery | done (M4) |
| 3–5 node cluster over TCP (length-prefixed postcard frames) | done (M5) |
| Linearizable reads via ReadIndex (leader leases optional); followers forward to the leader, or serve reads themselves with `--follower-reads` | done (M6, M11) |
| Snapshots and log compaction (`InstallSnapshot`) | done (M7) |
| Membership changes: single-server changes with learners, and joint consensus to replace several voters at once | done (M8, M11) |
| Deterministic simulator checking election safety, log matching, leader completeness and state machine safety | done (M2, M3, M6–M8) |
| Wing–Gong / Porcupine-style linearizability checker | done (M6) |
| Chaos harness on real processes, partitions via a Rust TCP proxy | done (M9); run on macOS |
| Live dashboard (axum + server-sent events): roles, terms, commit index; kill and partition buttons | done (M9) |
| Optional peer authentication with a shared secret: HMAC handshake and a tag on every frame (no encryption) | done (M11) |
| Benchmarks for 1-node and 3-node clusters with a Rust load generator | done (M10); measured on macOS |

## Architecture

```mermaid
flowchart LR
    subgraph clients[Clients]
        cli[redis-cli / Redis libraries]
        lg[ferrokv-loadgen]
    end
    subgraph node[Each ferrokv-server node]
        resp[RESP codec<br/>+ command parser]
        router[Router: leader check,<br/>forward, ReadIndex]
        driver[Raft driver<br/>ticks + Ready loop]
        core[ferrokv-raft<br/>pure state machine]
        kv[KV state machine<br/>strings + TTLs]
        wal[ferrokv-storage<br/>WAL + snapshots]
        peer[Peer transport<br/>TCP + postcard]
    end
    sim[ferrokv-sim<br/>seeded network, clock, faults]
    web[ferrokv-sim-wasm<br/>the project site and /sim]
    lin[ferrokv-linearizability<br/>history checker]
    chaos[ferrokv-chaos<br/>process kill + TCP proxy]
    dash[ferrokv-dashboard<br/>axum + SSE]
    cli --> resp --> router --> driver
    lg --> resp
    driver <--> core
    driver --> wal
    driver --> kv
    driver <--> peer
    sim -. drives the same core .-> core
    sim -. histories .-> lin
    web -. the simulator as WebAssembly .-> sim
    chaos -. histories .-> lin
    chaos -. spawns, kills, partitions .-> node
    dash -. uses its process and link control .-> chaos
    dash -. reads status .-> node
```

The key design choice: `ferrokv-raft` does no I/O. It takes messages, client
proposals and clock ticks, and returns what to persist, what to send and what
to apply. The server drives it with tokio and real sockets; the simulator
drives the very same code with a fake network and a virtual clock. Details in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Tech stack

| Choice | Why |
|---|---|
| Rust 1.99.1, edition 2024, Cargo workspace | Memory safety without a GC for a latency-sensitive server; crates enforce the architecture (the core cannot import tokio). `unsafe` is forbidden workspace-wide. |
| Sans-I/O Raft core + `rand_chacha` seeded PRNG | Makes deterministic, replayable simulation possible (the etcd/FoundationDB/TigerBeetle approach). |
| tokio, tokio-util, bytes | The standard async stack; codecs for RESP and peer frames. |
| serde + postcard | Compact, pure-Rust, serde-native binary format with a stable 1.x wire spec; bincode is unmaintained (RUSTSEC-2025-0141). |
| thiserror / anyhow | Typed errors in libraries, context-rich errors in binaries. |
| tracing + tracing-subscriber | Structured, per-node, per-term logs. |
| clap | Flags with `FERROKV_*` environment fallbacks. |
| proptest | Property tests for parsers, codecs and models. |
| `redis` crate (dev) | A real Redis client drives the integration tests. |
| axum + SSE | One-way live status stream for a dashboard page without a framework. |
| GitHub Actions | fmt, clippy `-D warnings`, tests, build, and a supply-chain gate on every push; a site check; Vercel deploys of the project site only after CI passes. |
| Vercel (project site only) | Static files in `site/`, no build step; the 3D opening screen is hand-written WebGL2; previews per pull request, production on `main`. |

Every dependency is pinned to a version at least 14 days old, checked by
`scripts/check_crate_ages.py` in CI. All choices and their alternatives are in
[docs/DECISIONS.md](docs/DECISIONS.md).

## Repository layout

```
crates/
  raft/             ferrokv-raft: pure Raft state machine (no I/O)
  storage/          ferrokv-storage: WAL segments, snapshots, recovery
  server/           ferrokv-server: RESP, KV + TTLs, Raft driver, peer networking (binary)
  sim/              ferrokv-sim: deterministic simulator and invariant checks
  sim-wasm/         ferrokv-sim-wasm: the simulator for the browser (site /sim)
  linearizability/  ferrokv-linearizability: history checker
  loadgen/          ferrokv-loadgen: load generator (binary)
  chaos/            ferrokv-chaos: real-process chaos harness with a TCP proxy
  dashboard/        ferrokv-dashboard: axum + SSE live view (static/index.html)
docs/               PLAN, ARCHITECTURE, DECISIONS, STATUS, BENCHMARKS, CHAOS, ANALYSIS, COMPAT
site/               the project site on Vercel: static files, no build step
scripts/            check.sh / check.ps1 (full check), check_crate_ages.py,
                    check_site.py (site vs PLAN.md),
                    windows-gnu/ (Windows GNU toolchain build fix)
.github/workflows/  CI and CD (ci.yml)
```

## Prerequisites

Setting up a new computer? [docs/SETUP.md](docs/SETUP.md) lists every tool, login and secret to set up again, and what already lives on GitHub and Vercel.

- [rustup](https://rustup.rs). The pinned toolchain (1.99.1 with clippy and
  rustfmt) installs automatically from `rust-toolchain.toml`.
- Python 3.11 or newer, for the crate-age check.
- Git.
- Windows: not tested (D-035). The MSVC toolchain should work as is. On the GNU toolchain without
  MinGW-w64 binutils, source `scripts/windows-gnu/env.sh` (or dot-source
  `env.ps1` in PowerShell) once per shell; it routes import-library
  generation through `rust-lld` (see DECISIONS D-010). The check scripts do
  this automatically.
- Optional, for manual testing from M1: `redis-cli` (on Windows, via WSL with
  `sudo apt install redis-tools`, or Memurai, a Redis-compatible Windows
  server that ships a CLI).
- Docker is **not** needed for anything.

## Getting started

These commands work today:

```bash
git clone https://github.com/JagratArora1/ferrokv.git
cd ferrokv
# Windows GNU toolchain only:  source scripts/windows-gnu/env.sh

cargo build --workspace                 # build everything
cargo test --workspace                  # run all tests
cargo run -p ferrokv-server -- --help   # node flags

bash scripts/check.sh                   # the full check CI runs
# PowerShell: powershell -ExecutionPolicy Bypass -File scripts\check.ps1
```

`cargo run -p ferrokv-server` listens on `127.0.0.1:7379`
(`redis-cli -p 7379`). `bash scripts/cluster.sh` starts three nodes on ports 7001
to 7003. To break a cluster on purpose, see [docs/CHAOS.md](docs/CHAOS.md), or
use the dashboard:

```bash
cargo build --release -p ferrokv-server -p ferrokv-dashboard
target/release/ferrokv-dashboard --nodes 5   # http://127.0.0.1:7400
```

## How it is tested and measured

| Layer | Method |
|---|---|
| Parsers and codecs | Unit tests plus property tests: encode/parse round trips, every prefix of a frame is "incomplete", random bytes never panic. Four coverage-guided fuzz targets, run in CI ([docs/FUZZING.md](docs/FUZZING.md)). |
| Raft core | Table-driven unit tests on the pure state machine. |
| Raft safety | Deterministic simulation over thousands of seeds with drops, delays, reordering, partitions, crashes and restarts; invariants checked after every step; bug-injection tests prove the checks catch real bugs. Replay any failure with `FERROKV_SIM_SEED=<seed>`. |
| Consistency | Recorded client histories checked for linearizability (simulator and chaos runs). |
| Real processes | Chaos harness: kill -9, restarts, symmetric and one-way partitions via a TCP proxy. Results, planted bugs and limits: [docs/ANALYSIS.md](docs/ANALYSIS.md). |
| Client compatibility | Integration tests with the `redis` crate; manual `redis-cli` sessions recorded per milestone. |
| Performance | `ferrokv-loadgen` (throughput, p50–p99.9 latency) and criterion microbenchmarks. |

## Results

One laptop (Apple M5, 10 cores, 16 GiB, macOS), 2026-12-25. Command:
`bash scripts/bench.sh`. Raw files: [`bench-results/2026-12-25/`](bench-results/2026-12-25/). More,
including what was not measured: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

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

After killing the leader, the next write succeeded after 709 ms (median of 20
kills; 529 to 962 ms).

## What I learned

- **A green simulator covers what its scenarios can reach, and nothing else.**
  10,000 seeds passed while the Raft core still had two real bugs, both found by
  code review. The extended simulator finds one of them in 3 of 40,000 seeds and
  never found the other in 200,000, so that schedule is now a hand-written test
  ([D-028](docs/DECISIONS.md)).
- **Nothing that cannot be sent may enter the log.** Three 6 MiB keys expiring
  together made one entry larger than a message between nodes may be. It was
  retried for ever and stopped every later write, and a new leader inherited it
  ([D-030](docs/DECISIONS.md)).
- **"It timed out" is not "it failed".** A write without an answer may still take
  effect. The server says which case it is (`TRYAGAIN` or `UNKNOWN`), and the
  checker has to allow for both outcomes.
- **Moving slow disk work to another thread is not enough.** Snapshots written in
  the background still delayed the log's own syncs, probably because both wait
  for the same disk. Syncing the snapshot every 2 MiB cut the longest pause from
  443-689 ms to 55-108 ms ([D-031](docs/DECISIONS.md)).

## Roadmap

| Milestone | Scope |
|---|---|
| M0 | Setup: workspace, CI, docs, RESP parser stub ✅ |
| M1 | Single-node KV over RESP with TTLs ✅ |
| M2 | Leader election in the simulator ✅ |
| M3 | Log replication and commit in the simulator ✅ |
| M4 | WAL persistence and crash recovery ✅ |
| M5 | 3-node cluster over TCP ✅ |
| M6 | Linearizable reads, follower forwarding, linearizability checker ✅ |
| M7 | Snapshots and compaction ✅ |
| M8 | Membership changes ✅ |
| M9 | Chaos harness and live dashboard ✅ |
| M10 | Benchmarks, blog post, demo video ✅ |
| M11 | Hardening: fuzzing, peer authentication, joint consensus, follower reads, chaos analysis ✅ |
| M12 | In-browser Raft simulator: the core and the simulator compiled to WebAssembly, on the project site ✅ |

Tasks and acceptance criteria for each: [docs/PLAN.md](docs/PLAN.md).

## Deployment

| Part | Runs on |
|---|---|
| Project site (`site/`) | Vercel project `ferrokv`: <https://ferrokv.jagratarora.com> |
| ferrokv nodes and the 3–5 node cluster | your machine (`127.0.0.1` by default) |
| Chaos harness and dashboard (M9) | your machine, localhost only |
| Hosted dashboard demo | optional, not started: a small always-free VM with private peer ports (PLAN M10) |

Only the static project site is on Vercel. A ferrokv node is a long-running
TCP server with Raft peer connections and a write-ahead log on disk, which a
serverless platform cannot host, so the real system runs locally. The site
is static files with a strict Content-Security-Policy (`site/vercel.json`).

GitHub Actions deploys it, and only after every CI job passes: a preview for
each pull request, production for each push to `main`, followed by a smoke
check of the live URL. The deploy jobs use the `VERCEL_TOKEN`
repository secret and skip with a notice without it. Details:
[ARCHITECTURE §14](docs/ARCHITECTURE.md#14-deployment-and-the-project-site) and
[DECISIONS D-019](docs/DECISIONS.md).

## References

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus
  Algorithm (Extended Version)*: <https://raft.github.io/raft.pdf>
- Diego Ongaro, *Consensus: Bridging Theory and Practice* (PhD thesis,
  Stanford, 2014), for pre-vote, membership changes and read-only queries:
  <https://github.com/ongardie/dissertation>
- MIT 6.5840 Distributed Systems (formerly 6.824), the learning path:
  <https://pdos.csail.mit.edu/6.824/>
- Jeannette Wing and Chun Gong, *Testing and Verifying Concurrent Objects*
  (1993), and Porcupine, a fast linearizability checker:
  <https://github.com/anishathalye/porcupine>
- etcd's Raft library, the model for the `Ready`-style interface:
  <https://github.com/etcd-io/raft>

## License

MIT. See [LICENSE](LICENSE).
