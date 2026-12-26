# ferrokv plan

The roadmap from scaffold to finished portfolio project. Work milestones in
order and tasks within a milestone in order. Each task is sized for one
session (1–3 hours) and must leave the full check green (see CLAUDE.md).
Tick a box only when the task's code and tests are merged on `main`.

Dependencies for a milestone are installed **when that milestone starts**,
after checking that each version is at least 14 days old (CLAUDE.md, "Hard
rules"). The ones listed below are candidates, not decisions; record the final
choice in DECISIONS.md.

Project site: `site/index.html` repeats the milestone list below. When a
milestone completes (or one is added or renamed), update the site in the same
commit; `python scripts/check_site.py` (in CI and the full check) fails if they
differ.

Seeds: "N seeds pass" means `FERROKV_SIM_SEEDS=N cargo test -p ferrokv-sim --release`
passes. Record the command and wall-clock time in STATUS.md when you run it.

---

## M0 — Setup ✅

Goal: a workspace any future session can build on without losing context.

- [x] Cargo workspace (edition 2024, resolver 3) with crates `raft`, `storage`, `server`, `sim`, `linearizability`, `loadgen`, `chaos`, `dashboard`
- [x] `rust-toolchain.toml` pinning 1.99.1 with clippy and rustfmt; `rustfmt.toml`, `clippy.toml`, workspace lints (`unsafe_code = "forbid"`)
- [x] Dependencies for M1–M2 pinned exactly, all published on or before 2026-11-09; `Cargo.lock` committed
- [x] `scripts/check_crate_ages.py` supply-chain gate; `scripts/check.sh` / `scripts/check.ps1` full check
- [x] RESP2 frame parser and encoder with limits, unit tests (PING, SET) and proptests
- [x] Smoke tests per crate: id types and election timeout (raft), segment names (storage), config and peer payload codec (server), seed runner and clock (sim), history validation and model trait (linearizability), CLI (loadgen), link table (chaos), static page (dashboard)
- [x] Windows GNU build fix for `raw-dylib` crates (`scripts/windows-gnu/`: env scripts + rust-lld `dlltool.cmd`)
- [x] CI on GitHub Actions: fmt, clippy `-D warnings`, tests, build, crate-age gate
- [x] README, CLAUDE.md, ARCHITECTURE, PLAN, DECISIONS, STATUS, LICENSE, `.env.example`

Acceptance (met): `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings`,
`cargo test --workspace --locked` and `cargo build --workspace --locked` pass in a fresh clone; CI is green.

---

## M1 — Single-node KV over RESP, with TTLs ✅

Goal: one `ferrokv-server` that `redis-cli` and the `redis` crate can use for
the whole command table in ARCHITECTURE §4.4 (minus `RAFT.*`), with correct
TTLs. No Raft yet, but the KV store is a deterministic `apply(command, now_ms)`
so it drops into Raft in M5 unchanged.

New deps: none expected (tokio, tokio-util, bytes, redis are installed). If
time-based tests need it, enable tokio's `test-util` feature.

- [x] `RespCodec` (`tokio_util::codec::Decoder`/`Encoder`) over `resp::parse`/`resp::encode`; protocol errors reply `-ERR Protocol error: ...` and close; tests with input split at every byte
- [x] Inline commands (`PING\r\n`, space-separated, quoted strings) in the codec
- [x] `Command` enum + parser from frames: PING, ECHO, GET, SET (EX/PX/NX/XX/GET), DEL, EXISTS, INCR/DECR/INCRBY/DECRBY, MGET, MSET, EXPIRE/PEXPIRE/TTL/PTTL/PERSIST, QUIT; Redis-identical error strings for arity, syntax, `WRONGTYPE`-free integer errors (check redis.io for exact text)
- [x] `KvStore`: `apply(KvCommand, now_ms) -> Reply` and read path with lazy expiry; expiry index; model-based proptest against a plain `HashMap` reference over random command sequences
- [x] Active expiry sweep (bounded batch per tick) for the single-node mode
- [x] TCP server: accept loop, task per connection, pipelined replies in order, max connections, graceful shutdown on Ctrl+C
- [x] Connection commands: `HELLO [2|3]` with RESP3 encoding (null `_`, map `%`, boolean `#`, double `,`), `CLIENT SETNAME/GETNAME/SETINFO`, `SELECT 0`, minimal `COMMAND`/`COMMAND DOCS`, `INFO server`
- [x] Integration tests with the `redis` crate (tokio-comp) against an in-process server on an ephemeral port: every command, TTL expiry with short `PX`, 1,000-command pipeline, error replies
- [x] One other client library (redis-py), recorded in `docs/COMPAT.md`
- [x] Manual `redis-cli` session (Homebrew, 2026-12-26), recorded in `docs/COMPAT.md`

Acceptance:
- Integration tests cover every command in the table and pass on macOS and Linux CI (D-035).
- A 1,000-command pipeline returns 1,000 replies in order.
- Random bytes into the codec never panic (proptest); random command sequences match the reference model.
- `redis-cli -p 7379` can `PING`, `SET k v EX 2`, `GET k`, `TTL k`, and sees the key expire (manual, recorded in COMPAT.md).

---

## M2 — Raft leader election in the simulator ✅

Goal: elections that are safe under any seed the simulator throws at them.

New deps: none expected.

- [x] Core types: `Entry`, `HardState`, `Message` (PreVote, RequestVote, responses, heartbeat-only AppendEntries), `Input`, `Ready`, `Status`
- [x] `RaftNode` roles and term rules (§5.1: higher term → follower), randomized election timer, vote rules (one vote per term, log up-to-date check §5.4.1), hard state in `Ready` before messages
- [x] Pre-vote (thesis §9.6), check-quorum, and ignoring votes while a leader is known (thesis §4.2.3)
- [x] Table-driven unit tests of the core (state + input → expected `Ready`)
- [x] Simulator world: N nodes, message queue with seeded delay/drop/duplicate (delay causes reordering), virtual ticks, directed partitions, crash/restart keeping only hard state
- [x] Election-safety invariant across the whole run (global term → leader map) and a liveness check (leader within a tick budget after faults heal)
- [x] Failure output: seed, replay command, last N events; a test that the same seed gives an identical event-trace hash
- [x] Bug injection under `cfg(test)` (e.g. "grant two votes per term") with a test that the simulator catches it

Acceptance:
- Default `cargo test -p ferrokv-sim` (a few hundred seeds) finishes in under 30 s.
- 10,000 seeds pass with drops, delays, partitions and crash/restart.
- Every injected bug is caught, and replaying its seed reproduces the identical trace.

---

## M3 — Log replication and commit in the simulator ✅

Goal: the full normal-case protocol, proven safe in simulation.

New deps: none expected.

- [x] In-memory log with a start offset (ready for compaction), `AppendEntries` with `prev_log_index/term`, follower conflict truncation, conflict hint (term + first index)
- [x] Leader `next_index`/`match_index`, commit only current-term entries by counting (§5.4.2), no-op on election, `leader_commit` propagation
- [x] Proposal API with `ProposalId`; `NotLeader { leader_hint }` for proposals on followers
- [x] Flow control: max entries and bytes per message, max in-flight appends per follower
- [x] Simulated storage with `Persisted` acks; simulated clients proposing operations and recording results
- [x] Invariants: leader append-only, log matching, leader completeness, state machine safety
- [x] Hand-written Figure 8 scenario (§5.4.2) as a deterministic test
- [x] Bug injection per invariant (e.g. commit a previous-term entry by replica count) with tests that each is caught

Acceptance:
- 10,000 seeds pass all five invariants under drops, delays, partitions and crashes.
- The Figure 8 test passes, and fails if the current-term commit rule is removed.

---

## M4 — WAL persistence and crash recovery ✅

Goal: nothing acknowledged is ever lost across crashes; torn writes are handled.

New deps (check ages first): a CRC32C crate (`crc32c` or `crc32fast`; must build without a C compiler), `tempfile` (dev).

- [x] Record format `[len][crc][kind][payload]` encode/decode, proptest round trip, corruption detection
- [x] Segment writer: batch append + `sync_data`, roll at 64 MiB, new segment synced before use
- [x] Hard state file: write temp, `fsync`, rename (directory sync on Linux; document Windows behaviour)
- [x] Recovery: verify every record; truncate a torn tail in the last segment; refuse to start on corruption elsewhere; tests that cut or corrupt a file at every byte offset
- [x] Suffix truncation (`truncate_from`) and its recovery
- [x] `Storage` API used by the driver; the simulator's storage model loses the un-acknowledged suffix on crash
- [x] Measure `fsync` latency and batch-size effect (criterion, on the macOS laptop; Windows not measured); raw numbers in `docs/BENCHMARKS.md`

Acceptance:
- Recovery tests at every truncation and corruption offset pass.
- 10,000 seeds pass with crash-anywhere (including mid-write) enabled.

---

## M5 — Networked 3-node cluster over real TCP ✅

Goal: the same core, now driving real nodes.

New deps (check ages first): `rand` feature `sys_rng` for OS seeding (pulls `getrandom`); add `ferrokv-storage` to the server.

- [x] Raft driver task: owns `RaftNode`, ticks every 10 ms, channels for proposals and peer messages, `Ready` loop that honours the persistence contract (storage on a dedicated blocking thread)
- [x] Peer transport: listener, outbound connections with backoff, `Hello` handshake, `LengthDelimitedCodec` + postcard, bounded send queues (drop when full)
- [x] KV through Raft: writes propose → commit → apply → reply via `ProposalId`; TTL deadlines set by the leader; leader-driven `ExpireDue`
- [x] Config `--peers`, `--peer-listen`, `--cluster-id`; `scripts/cluster.sh` and `scripts/cluster.ps1` start a local 3-node cluster
- [x] `INFO raft` and `RAFT.STATUS`
- [x] Integration test: 3 nodes in-process on ephemeral ports; write, kill the leader, new leader, data intact
- [x] Integration test: stop all nodes, restart from their data dirs, data intact

Acceptance:
- The local cluster script starts 3 nodes; the `redis` crate can write through the leader.
- Killing the leader elects a new one in about a second with default timeouts (measured, recorded).
- Committed data survives a full-cluster restart; tests pass on macOS and Linux CI (D-035).

---

## M6 — Linearizable reads, client redirection, linearizability checker ✅
Goal: reads are linearizable and a checker proves it on recorded histories.

New deps: none expected.

- [x] ReadIndex in the core (read context carried by heartbeats); unit and sim tests
- [x] Lease reads behind a flag, with a sim test that includes bounded clock drift (core and simulator only; the server does not offer them, D-027)
- [x] Follower handling: forward to leader (default), `-MOVED` redirect mode (verify `redis-cli -c` behaviour), `-TRYAGAIN` when no leader is known
- [x] Checker: Wing–Gong search with memoization and per-key partitioning; register-model tests
- [x] Checker tests: hand-written good and bad histories (stale read, lost write), proptest sequential histories (always linearizable), unknown outcomes
- [x] Simulator records client histories (unknown outcomes on crash/timeout) and checks every seed
- [x] Bug injection: serve reads from local state without ReadIndex; the checker must find it
- [ ] Optional: `AUTH` with a configured password

Acceptance:
- Histories from 10,000 seeds are linearizable; the injected stale-read bug is detected with a printed counterexample.
- An integration test reading through a follower in forward mode passes.

---

## M7 — Snapshots and log compaction ✅
Goal: bounded disk and memory under sustained writes; lagging nodes catch up.

New deps: none expected.

- [x] KV snapshot encode/restore (postcard + CRC) with proptest round trip
- [x] Core: snapshot metadata, log offset, compaction call, chunked `InstallSnapshot`
- [x] Storage: snapshot files written atomically, covered segments deleted, recovery from snapshot + WAL tail
- [x] Simulator: compaction at random points; far-behind followers receive snapshots; all invariants still hold
- [x] Integration test: a node is down while the leader compacts; on restart it catches up by snapshot

Acceptance:
- Log size stays bounded in a sustained-write test.
- 10,000 seeds pass with compaction enabled; the snapshot catch-up test passes.

---

## M8 — Membership changes ✅
Goal: grow and shrink a live cluster safely.

New deps: none expected.

- [x] Configuration entries; a configuration applies when appended; one pending change at a time; leader must have committed a current-term entry first
- [x] Learners (non-voting) and promotion once caught up (thesis §4.2.1)
- [x] Removal, including the leader stepping down after the change commits (thesis §4.2.2)
- [x] `RAFT.MEMBERS`, `RAFT.ADDLEARNER`, `RAFT.PROMOTE`, `RAFT.REMOVE`; configuration stored in snapshots
- [x] Simulator: random 3 → 5 → 3 changes under faults; election safety per configuration
- [x] Optional: leadership transfer (`TimeoutNow`, `RAFT.TRANSFER`)
- [x] Stretch: joint consensus (thesis §4.3), done in M11

Acceptance:
- 10,000 seeds with membership changes and faults pass all invariants.
- An integration test adds a 4th node to a running cluster, then removes the leader, with no lost writes.

---

## M9 — Chaos harness and live dashboard ✅

Goal: the same guarantees, shown on real processes and a live UI.

Where it runs: on a developer machine, localhost only. The harness spawns and
kills processes and the dashboard controls them, so neither is deployed to
Vercel (a serverless platform cannot host long-running TCP servers). A hosted
demo is the optional VM task in M10.

New deps (check ages first): `axum` (0.8.x), `tokio-stream` (SSE), `serde_json`.

- [x] TCP proxy per directed peer link driven by `LinkTable`: pass, drop (blackhole), delay
- [x] Process controller: spawn N `ferrokv-server` processes with their own data dirs and proxied peer addresses; kill, restart, capture logs
- [x] Workload recorder (monotonic clock) and checker run at the end; report in `chaos-runs/<timestamp>/`
- [x] Seeded fault schedules: kill leader, random kills, partitions, one-way partitions
- [x] Dashboard: axum, `/events` SSE from `RAFT.STATUS` polling, static page, control endpoints that require the `x-ferrokv-dashboard` header, localhost only
- [x] Docs: how to run the chaos harness and the dashboard (`docs/CHAOS.md`)
- [x] A dashboard GIF for the README (`docs/images/dashboard.gif`)

Acceptance:
- A 5-node, 5-minute chaos run on macOS (D-035) ends with verdict "linearizable".
- Killing the leader from the dashboard shows the role change live.
- A test shows control endpoints reject requests without the header.

---

## M10 — Benchmarks, blog post, demo video, portfolio card ✅

Goal: publish honest results and tell the story.

New deps (check ages first): `hdrhistogram`, `criterion` (0.8.x), `serde_json`; `tokio`/`bytes` in loadgen.

- [x] Load generator: connections, pipelining, GET/SET mix, warm-up, HDR histogram, JSON + Markdown output
- [x] Criterion microbenchmarks: RESP parse, WAL append batch, checker on fixed histories
- [x] Runs: 1 node (fsync on and off) and 3 nodes; 3 runs each; machine, OS and commands recorded; raw JSON committed under `bench-results/`; summary in `docs/BENCHMARKS.md` and the README. Optional: Redis/Memurai on the same machine as a baseline
- [x] README: results table, updated diagram, dashboard GIF, "what I learned"
- [x] Blog post (https://www.jagratarora.com/blog/ferrokv-raft-from-scratch, 2026-12-25) in `C:\Users\hp\Downloads\Jagrat_Portfolio\content\blog\<slug>.md` (front matter `title`, `description`, `date`, `topic`): design, the simulator, a real bug it caught, benchmark numbers, references (Raft paper, Ongaro thesis, MIT 6.5840)
- [x] Portfolio card (live 2026-12-25): add ferrokv to the `projects` array in `Jagrat_Portfolio/src/constants/index.js` with `type: "personal"` and https://ferrokv.jagratarora.com as its live link; deploy that repo with its linked Vercel CLI and a pinned CLI version at least 14 days old (pushing does not auto-deploy)
- [x] Demo video script `docs/DEMO-SCRIPT.md` (2–3 min: redis-cli on a follower, kill the leader on the dashboard, chaos run verdict, sim replaying a seed, benchmark table)
- [x] Record the demo video (https://www.jagratarora.com/videos/ferrokv-demo.mp4, 2026-12-26, D-036)

Acceptance:
- Every number in the README traces to a committed raw result file and command.
- The blog post and portfolio card are live; the video is linked from the README.

### Deployment

ferrokv itself (nodes, cluster, dashboard, chaos harness) runs locally. Only
the static project site in `site/` is on Vercel, and that part was done early
(DECISIONS D-019).

- [x] Project site `site/` (static HTML and CSS, no build step) on Vercel project `ferrokv`, with security headers; GitHub Actions CD: a preview per pull request and production on `main`, both only after CI passes (2026-11-23, D-019)
- [x] Update the site with M10 results: the benchmark table (only numbers from committed raw files)
- [x] Link the demo video and the blog post from the site
- [x] Custom domain for the site: ferrokv.jagratarora.com
- [ ] Optional: a hosted dashboard demo on an always-free VM (Oracle Cloud Always Free, Google Cloud's free e2-micro); verify current free-tier terms before choosing, keep the peer ports private, and expose only the dashboard. Not required for "done".

---

## M11 — Hardening (stretch) ✅

- [x] `cargo-fuzz` targets for the RESP codec and WAL reader, and for client requests and peer frames; run in Linux CI (`fuzz.yml`) and with `scripts/fuzz.sh` where there is a C++ compiler (`docs/FUZZING.md`, D-037)
- [x] Peer authentication: HMAC handshake with pure-Rust RustCrypto crates, and a tag on every frame (`--peer-secret-file`, D-038)
- [x] Joint consensus, if M8 shipped single-server changes only (`RAFT.SETVOTERS`, D-039)
- [x] Follower reads via ReadIndex (`--follower-reads`, D-040)
- [x] A Jepsen-style write-up of the chaos results (`docs/ANALYSIS.md`)

---

## M12 — In-browser Raft simulator ✅
Goal: visitors to the project site watch a seeded Raft cluster run in their
browser, kill nodes and partition the network, and see the safety invariants
hold. This works because `ferrokv-raft` is a pure state machine and
`ferrokv-sim` drives it with a virtual clock and a seeded PRNG: no sockets,
files, threads or wall clock, so both compile to WebAssembly unchanged and a
seed replays the same run in the browser as on the command line.

Order: needs M2–M4 (election, replication and the storage model in the
simulator); M7 and M8 make it richer but are not required. It may be done
before M11, which is a stretch milestone. Plan only until then: do not install
the WASM tooling early.

New deps (check ages first, when this milestone starts): the
`wasm32-unknown-unknown` rustup target, `wasm-bindgen` and the
`wasm-bindgen-cli` of the same version, `serde_json` for the state snapshots.
All pure Rust; confirm no C compiler is needed and record them in DECISIONS.md.

- [x] `cargo check -p ferrokv-raft -p ferrokv-sim --target wasm32-unknown-unknown` passes; nothing in either crate pulls in `getrandom`, threads or `std::time`
- [x] New crate `crates/sim-wasm` (cdylib): a thin `wasm-bindgen` wrapper over the simulator world (`new(seed, nodes)`, `step(n)`, `kill(id)`, `restart(id)`, `partition(a, b)`, `heal()`, `state()` as JSON: roles, terms, logs, commit indexes, messages in flight); `raft` and `sim` stay free of wasm-bindgen
- [x] CI builds the wrapper (pinned `wasm-bindgen-cli`) and hands the output to the deploy jobs, which copy it into `site/sim/` before `vercel build`; the site stays build-free otherwise, and nothing generated is committed
- [x] Page `site/sim/index.html`: one small ES module, no framework; renders nodes, roles, terms, logs and messages; controls for seed, play/pause/step, kill, restart, partition and heal; keyboard accessible, a text summary of the cluster state for screen readers, `textContent` only, works at phone width
- [x] CSP for `/sim` only: `script-src 'self' 'wasm-unsafe-eval'`; every other page keeps no `script-src`
- [x] Live invariant panel (election safety, log matching, leader completeness, state machine safety) and a shareable "replay this seed" URL that matches `FERROKV_SIM_SEED=<seed>` on the command line
- [x] Test: for fixed seeds, the wrapper's event-trace hash equals the native simulator's; record the `.wasm` size in STATUS.md

Acceptance:
- The same seed gives the same trace hash natively and in the browser.
- On the live site, killing the leader shows a new leader being elected, a partitioned minority cannot commit writes, and every invariant stays green.
- The page passes `scripts/check_site.py`, works at phone width and with the keyboard only.

---

## Optional integrations with Jagrat's other projects

- **codewarden** can review pull requests on this repo.
- **tracehive** could ingest ferrokv's `tracing` output (an OpenTelemetry exporter would be a new dependency; check it builds without a C compiler).
- **latchkey** / **knitpad** could use ferrokv as a Redis-compatible store for sessions or presence data, as a dogfooding demo.
