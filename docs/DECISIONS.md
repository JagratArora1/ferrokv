# Decisions

An ADR-lite log. Each entry: date, decision, alternatives considered, and why.
Add an entry for every design choice or dependency change; never edit an old
entry's decision, supersede it with a new one that links back.

---

## D-001 — Rust 1.99.1, edition 2024, one Cargo workspace (2026-11-23)

- **Decision:** Rust 1.99.1 pinned in `rust-toolchain.toml` (with clippy and
  rustfmt), edition 2024, resolver 3, one workspace with crates under
  `crates/`. Shared versions live in `[workspace.dependencies]`, shared lints
  in `[workspace.lints]` (`unsafe_code = "forbid"`, `unwrap_used` and friends
  as warnings, which CI turns into errors).
- **Alternatives:** separate repositories per component; a single crate with
  modules.
- **Why:** the crate boundaries enforce the architecture (the Raft core cannot
  accidentally import tokio), while one workspace keeps one lockfile, one CI
  job and atomic cross-crate changes. Pinning the toolchain makes local and CI
  lint results identical.

## D-002 — A sans-I/O Raft core driven by inputs and a `Ready` output (2026-11-23)

- **Decision:** `ferrokv-raft` is a pure, deterministic state machine: inputs
  are messages, proposals, ticks and persistence acks; output is a `Ready`
  (hard state and entries to persist, messages to send, entries to apply,
  read states). No async, no I/O, no wall clock; randomness comes from a
  seeded PRNG the node owns.
- **Alternatives:** an async Raft that owns its network and storage (the
  openraft style); an actor per node with real timers.
- **Why:** the same code runs in the server and in the simulator, so a seeded
  simulation tests production logic, and failures replay exactly. This is the
  approach of etcd's `raft` package and of simulation-tested systems such as
  FoundationDB and TigerBeetle.

## D-003 — Raft written from scratch; no openraft or raft-rs (2026-11-23)

- **Decision:** implement Raft ourselves from the extended paper and Ongaro's
  thesis.
- **Alternatives:** `openraft`, `raft-rs` (TiKV).
- **Why:** demonstrating consensus depth is the purpose of the project. The
  libraries are good references for edge cases, but no code is copied.

## D-004 — Peer and snapshot encoding: postcard 1.1.3 (2026-11-23)

- **Decision:** serde + `postcard` (`default-features = false`,
  `features = ["use-std"]`) for peer message payloads, WAL record payloads and
  snapshots. Frames are length-prefixed by `tokio_util`'s
  `LengthDelimitedCodec`.
- **Alternatives:**
  - `bincode`: RustSec advisory RUSTSEC-2025-0141 (2025-12-16) marks it
    unmaintained; its team ceased development permanently.
  - `bitcode` 0.6.9: compact and fast, but its own derive is the main API and
    serde support is secondary; a smaller ecosystem.
  - `rkyv`: zero-copy, but a much more complex API, more than this needs.
  - `serde_json`: larger and slower on the wire; fine for the dashboard only.
  - protobuf (`prost`): needs `protoc` or a build step, which the spec rules out.
- **Why:** postcard is serde-native, pure Rust (no C build step), compact
  (varints), has a documented, stable 1.x wire format, and is actively
  maintained (1.2.0 shipped on 2026-11-21; too new to install under the
  14-day rule, so 1.1.3). Default features are off because the default
  `heapless-cas` feature pulls `heapless`, which a std server does not need.

## D-005 — Seedable randomness: rand 0.10.3 + rand_chacha 0.10.0 (2026-11-23)

- **Decision:** the core's PRNG is `rand_chacha::ChaCha8Rng`, seeded with a
  `u64` (`ferrokv_raft::rng_from_seed`). `rand` is used with
  `default-features = false, features = ["std"]` for the `Rng`/`RngExt`
  helpers (no OS entropy in the core).
- **Alternatives:** `rand::rngs::StdRng` (its algorithm may change between
  `rand` releases, so seeds would not replay across upgrades); `rand_pcg`,
  `rand_xoshiro` (fine, but ChaCha is the conventional choice for a
  documented, value-stable stream); a hand-rolled PRNG.
- **Why:** reproducing a simulator failure from its seed depends on a stable
  output stream. `rand` 0.10.3 also includes the fix for RUSTSEC-2026-0097
  (patched in >= 0.10.1); ferrokv does not use `rand::rng()` anyway.

## D-006 — Errors, logging, CLI (2026-11-23)

- **Decision:** `thiserror` 2.0.21 for typed errors in libraries; `anyhow`
  1.0.104 only in binaries and tests. `tracing` 0.1.44 +
  `tracing-subscriber` 0.3.23 (`env-filter`, `RUST_LOG`). `clap` 4.6.7
  (`derive`, `env`) for flags that can also come from `FERROKV_*` variables.
- **Alternatives:** `log` + `env_logger`; `snafu`; `argh`/`pico-args`.
- **Why:** the de facto standard stack; structured spans in `tracing` make
  per-node, per-term logs readable when debugging a cluster, and the
  simulator can capture them per seed.

## D-007 — Async runtime and framing: tokio 1.54.1, tokio-util 0.7.20, bytes 1.12.1 (2026-11-23)

- **Decision:** tokio (multi-thread runtime) for the server, chaos harness and
  load generator; `tokio-util` codecs for RESP and peer frames; `bytes` for
  zero-copy buffers.
- **Alternatives:** `async-std` (discontinued), `smol`, thread-per-connection
  with blocking I/O.
- **Why:** the ecosystem default (axum, the `redis` crate and tokio-util all
  build on it); the core stays runtime-agnostic regardless.

## D-008 — Testing tools: proptest 1.12.0, the `redis` crate 1.8.1, criterion later (2026-11-23)

- **Decision:** `proptest` for property tests (parsers, codecs, models);
  `redis` 1.8.1 as a dev-dependency (`default-features = false`,
  `features = ["tokio-comp"]`) to drive the server in integration tests,
  because `redis-cli` is not installed on the dev machine; `criterion` for
  microbenchmarks when M4/M10 need them (installed then).
- **Alternatives:** `quickcheck`; shelling out to `redis-cli` in tests;
  `fred` as the Redis client; a custom bench harness only.
- **Why:** proptest's shrinking and strategies suit protocol testing; the
  `redis` crate is the most used Rust client, so passing its tests is
  meaningful compatibility evidence; default features are off to avoid
  pulling in unneeded modules.

## D-009 — Supply-chain policy: exact pins, 14-day minimum age, gate in CI (2026-11-23)

- **Decision:** every external crate is pinned with `=x.y.z` in
  `[workspace.dependencies]`. The lockfile is generated with Cargo's
  publish-time filter so transitive crates also respect the cutoff:
  `RUSTC_BOOTSTRAP=1 cargo generate-lockfile -Zunstable-options --publish-time <cutoff>T23:59:59Z`
  (the flag is unstable; `RUSTC_BOOTSTRAP=1` enables it on the stable
  toolchain for this one command only). `scripts/check_crate_ages.py` verifies
  every locked crate against the crates.io index and runs in CI.
- **Alternatives:** caret requirements with a lockfile only; `cargo-deny`
  (good for advisories and licenses, but it does not check publish age);
  vendoring.
- **Why:** the project rule is that nothing published in the last 14 days is
  installed. Exact pins stop `cargo update` from silently moving direct
  dependencies; the publish-time filter and the gate cover transitive ones.

## D-010 — Windows GNU toolchain: build `raw-dylib` crates without binutils (2026-11-23)

- **Decision:** on `x86_64-pc-windows-gnu`, sourcing
  `scripts/windows-gnu/env.sh` (Git Bash) or dot-sourcing
  `scripts/windows-gnu/env.ps1` (PowerShell) sets
  `CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUSTFLAGS="-C dlltool=<abs path>/scripts/windows-gnu/dlltool.cmd"`.
  `dlltool.cmd` stands in for GNU `dlltool` and builds the import libraries
  with the toolchain's own `rust-lld` (`lld-link /lib /def:`). The check
  scripts source it automatically. On any other host, or when real binutils
  are on PATH, the env scripts do nothing; Linux CI never uses them.
- **Context:** `windows-sys` 0.61 (via `windows-link`) and `getrandom` 0.4 use
  `raw-dylib`. On windows-gnu, rustc then calls binutils `dlltool`, which in
  turn needs the GNU assembler `as`. The dev machine has neither (rustup's
  self-contained MinGW pieces ship `dlltool.exe` but no `as.exe`), so tokio,
  clap and proptest failed to build. `cargo clippy`/`cargo check` still work
  without the fix (they do not generate code); `cargo build`/`test` do not.
- **Why not `.cargo/config.toml`:** tried first. `target.<triple>.rustflags`
  takes no config-relative paths, and rustc runs from each registry crate's
  own directory, so a relative `-C dlltool=scripts/...` fails with "The
  system cannot find the path specified". An absolute path cannot be
  committed.
- **Alternatives:** install MSYS2/MinGW-w64 binutils (a machine-level install
  outside the repo, Jagrat's call); the MSVC toolchain (needs Visual Studio
  Build Tools); pinning old `windows-sys` versions that ship import libraries
  (fragile and works against "use maintained versions"); setting the
  environment variable permanently for the user account (also machine-level).
- **Why:** it keeps the repo self-contained and needs nothing beyond the
  pinned Rust toolchain. The full test suite (which exercises `getrandom` and
  tokio's Windows I/O) passes with it. rustc's source notes that GNU `ld` once
  produced crashing executables from LLVM-made import libraries; that did not
  reproduce with the toolchain's GNU ld 2.44, but it is the first suspect if a
  Windows-only crash in a system call ever appears. If MinGW-w64 binutils are
  installed later, stop sourcing the env script (it already detects them).

## D-011 — Ports and bind addresses (2026-11-23)

- **Decision:** a node's client port defaults to `127.0.0.1:7379`; local
  multi-node scripts use client ports 7001–7005 and peer ports 7101–7105.
  Everything binds to loopback unless a flag says otherwise.
- **Alternatives:** Redis's 6379.
- **Why:** running a real Redis (or Memurai) on 6379 side by side is needed
  for optional benchmark baselines; loopback by default because the peer
  protocol is unauthenticated.

## D-012 — RESP parser limits (2026-11-23)

- **Changed by D-025:** values up to 8 MiB, requests up to 12 MiB.
- **Decision:** bulk strings up to 64 MiB, arrays up to 1,048,576 elements,
  nesting depth 8, header lines up to 64 KiB; all configurable via
  `resp::Limits`. Lengths are checked before allocating, and array
  pre-allocation is capped at 64 slots.
- **Alternatives:** Redis's defaults (512 MB `proto-max-bulk-len`); no limits.
- **Why:** a KV store for small values does not need 512 MB values, and
  bounding every wire length before allocation removes a cheap
  memory-exhaustion attack.

## D-013 — TTLs are absolute deadlines chosen by the leader; expiry is replicated (2026-11-23)

- **Decision:** `EX`/`PX`/`EXPIRE` are turned into absolute Unix-ms deadlines
  when the leader proposes the command. Reads treat past-deadline keys as
  missing; deletion of expired keys is proposed by the leader as
  `ExpireDue` entries. Followers never expire on their own.
- **Alternatives:** relative TTLs evaluated at apply time (non-deterministic
  across replicas); each replica expiring independently.
- **Why:** replicas must reach identical state from the same log. This is
  also how Redis replication behaves (replicas wait for the primary's `DEL`).
  The cost is TTL precision across failovers with skewed clocks, which is
  documented.

## D-014 — Followers forward client requests to the leader by default (2026-11-23)

- **Decision:** a follower forwards commands to the leader over the peer
  connection and relays the reply; a `-MOVED 0 host:port` redirect mode is an
  option; `-TRYAGAIN` when no leader is known.
- **Alternatives:** redirect only; serve stale reads locally.
- **Why:** forwarding works with plain `redis-cli` and every client library,
  which do not understand redirects outside Redis Cluster mode. Stale local
  reads would break linearizability.

## D-015 — Membership: single-server changes and learners first (2026-11-23)

- **Decision:** implement single-server changes (thesis §4.1) with learners,
  including the rule that a leader commits an entry in its term before a
  change; joint consensus is a stretch goal.
- **Alternatives:** joint consensus first.
- **Why:** single-server changes are simpler to get right and cover adding
  and removing nodes one at a time, which is what the demo needs.

## D-016 — Chaos harness uses an in-process Rust TCP proxy (2026-11-23)

- **Decision:** partitions and delays are made by a proxy that sits on every
  directed peer link (`LinkTable` decides what passes). Nodes are real
  processes killed with `Child::kill`.
- **Alternatives:** Docker networks, iptables/tc, Toxiproxy, Jepsen.
- **Why:** it works on Windows without Docker or admin rights and is
  scriptable from Rust. It cannot model kernel-level effects (for example,
  partial packet loss within a TCP stream); the simulator covers
  message-level faults.

## D-017 — Dashboard: axum + server-sent events + one static page (2026-11-23)

- **Decision:** axum (M9) serves one embedded HTML page with no framework and
  an SSE stream; mutating endpoints require a custom header.
- **Alternatives:** WebSockets; a React/Next.js front end.
- **Why:** the data flows one way (status out), which is exactly what SSE is
  for; one static file keeps the demo dependency-free. The custom header is a
  cheap CSRF guard for a localhost tool.

## D-018 — CI: GitHub Actions on ubuntu-latest only (2026-11-23)

- **Decision:** one job (crate-age gate, fmt, clippy `-D warnings`, test,
  build) on `ubuntu-latest`, using `actions/checkout@v7` and
  `Swatinem/rust-cache@v2`; the toolchain is installed with `rustup`.
- **Alternatives:** a Windows runner too; `dtolnay/rust-toolchain`.
- **Why:** the repo is private, and private-repo minutes on Windows runners
  are billed at a higher rate; Windows is covered by local runs on Jagrat's
  machine (record them in STATUS.md). `rustup` is preinstalled on GitHub's
  runners, so no extra action is needed. Revisit if Windows-only bugs appear.

## D-019 — Project site on Vercel, deployed by GitHub Actions after CI (2026-11-23)

- **Decision:** ferrokv itself is not deployed anywhere. Nodes are
  long-running TCP servers with Raft peer connections and a WAL on disk, and
  the chaos harness and dashboard spawn and kill those processes, so none of
  it can run on Vercel (serverless functions are request/response only). The
  cluster, dashboard and chaos harness stay local tools (localhost only); a
  hosted dashboard demo on a small VM stays optional (PLAN M10).
  What goes on Vercel is a **project site** in `site/`: plain HTML and CSS,
  no framework, no build step, no JavaScript, explaining the project, its
  architecture, testing approach, roadmap and how to run it locally.
  - Vercel project `ferrokv` in scope `jagrat-aroras-projects`, framework
    "Other", **not connected to the GitHub repo**; `site/vercel.json` also
    sets `"git": {"deploymentEnabled": false}`. The CLI runs from inside
    `site/` (linked there, `site/.vercel/` gitignored), so the project's root
    directory is the uploaded folder and nothing outside `site/` is uploaded.
    `site/.vercelignore` keeps local `.env*` files (written by `vercel link`)
    out of every upload.
  - Deploy jobs live in `ci.yml` (not a separate `workflow_run` workflow):
    `needs: [check, site, vercel-token]` gates them on every CI job directly,
    the pull-request context needed for previews is at hand, and changes to
    the deploy jobs are exercised by the pull request that makes them
    (`workflow_run` always runs the default branch's copy).
  - Pull requests get a preview (`environment: preview`), pushes to `main`
    a production deploy (`environment: production`), both via
    `vercel pull` → `vercel build` → `vercel deploy --prebuilt`, with the
    Vercel CLI pinned (65.12.1, published 2026-11-06) and installed with
    `npm --before=2026-11-09`. The production job curls
    https://ferrokv.vercel.app and fails unless it gets 200, the page and the
    CSP header.
  - A `vercel-token` job reports whether the `VERCEL_TOKEN` secret exists;
    without it the deploy jobs are skipped with a notice, so CI stays green.
  - Concurrency: CI runs on pull requests cancel superseded runs (and the
    preview job has its own cancel group); runs on `main` are no longer
    cancelled, and production deploys share one non-cancelling group.
  - Security headers in `site/vercel.json`: a strict CSP
    (`default-src 'none'; style-src 'self'; img-src 'self'`, no scripts),
    HSTS, `nosniff`, `X-Frame-Options: DENY`, a referrer policy, a
    permissions policy and COOP/CORP. Preview URLs keep Vercel's default
    Deployment Protection; production is public. The CSP also blocks
    Vercel's preview toolbar script, which is acceptable.
  - Drift guard: `scripts/check_site.py` (CI job `site`, and the local full
    check) fails if the site's milestone list, statuses or status line differ
    from `docs/PLAN.md`.
- **Alternatives:** a framework site (Next.js, Astro) — a build step and
  dependencies for one page; GitHub Pages — needs a public repo or a paid
  plan for private ones; Vercel's Git integration — deploys before CI passes
  and would deploy twice alongside Actions; documenting "update the site" in
  CLAUDE.md only — easy to forget, while the script is a short, stdlib-only
  Python check that fails loudly.
- **Why:** a public page is the only part of a TCP/Raft system that a
  serverless host can serve, and it is what a reviewer opens first. Deploying
  only after CI keeps the page from advertising a broken commit. Planned next
  for the site: the in-browser simulator (PLAN M12), which will need
  `script-src 'self' 'wasm-unsafe-eval'` on its own page only.

## D-020 — Interfaces first, then milestones built in parallel (2026-12-25)

- **Decision:** the Raft core's public types (`message.rs`, and `Config`,
  `Input`, `Ready`, `Status` in `node.rs`) were fixed before their behaviour,
  so the core, the simulator, storage, the server and the checker could be
  built side by side in separate worktrees and merged in milestone order.
- Choices in those types:
  - A configuration entry stores the complete resulting `Membership`, not a
    delta, so recovery and snapshots never replay changes. Addresses travel
    with it as strings the core does not read.
  - The core holds the latest snapshot's bytes (`Arc<Vec<u8>>`) so it can send
    chunks without asking the driver. Costs one encoded copy in memory; keeps
    the core free of I/O and the simulator simple.
  - All messages of a `Ready` wait for its fsync. The leader could send
    `AppendEntries` in parallel with its own fsync (thesis §10.2.1); that is
    left as a measured optimisation.
- **Alternatives:** strictly one milestone at a time (simpler to review, much
  slower); deltas in configuration entries (smaller, but every reader has to
  fold them).

## D-021 — Dependencies for M4–M10; serde bumped off a yanked version (2026-12-25)

- **Added** (all published on or before 2026-12-10, exact pins, no C compiler):
  `crc32c` 0.6.9 (Castagnoli, matches the documented record format),
  `futures-util` 0.3.34, `axum` 0.8.9, `tokio-stream` 0.1.19, `serde_json`
  1.0.157, `hdrhistogram` 7.6.0 (without its default features); for tests and
  benches `tempfile` 3.27.0 and `criterion` 0.7.0.
- **criterion 0.7, not 0.8:** 0.8 depends on `alloca`, which builds C code with
  `cc`; that breaks the no-C-compiler rule.
- **serde 1.0.229 → 1.0.230:** 1.0.229 (and `pin-project-lite` 0.2.17) were
  yanked from crates.io after M0. The lockfile was re-resolved with
  `--publish-time 2026-12-10T23:59:59Z`.
- `rand`'s `sys_rng` feature is enabled in the server only, so `ferrokv-raft`
  built on its own still has no OS randomness.

## D-022 — Replicated commands carry the leader's clock (2026-12-25)

- **Decision:** the log stores `StampedCommand { now_ms, command }`. `apply`
  never reads a clock: the store keeps the highest `now_ms` it has seen as a
  logical clock (part of the snapshot) and decides expiry with that. The leader
  stamps with `max(wall clock, store clock)`. TTLs stay relative until the
  leader stamps them, also for forwarded writes (D-013). `ExpireDue` needs no
  time of its own.
- **Why:** replicas apply an entry at different moments. If `SET NX` or `INCR`
  on an expired key looked at the local clock, replicas would diverge. Keeping
  the maximum means an expired key cannot come back after failover to a node
  with a slower clock.
- **Cost:** one leader with a clock far in the future makes keys expire early.
  Replicas still agree.

## D-023 — Telling a torn write from corruption in the WAL (2026-12-25)

- **Decision:** every synced batch starts with a `Batch` record (random segment
  id plus its own offset). A bad record followed by an intact `Batch` record is
  corruption and the node refuses to start; otherwise it is a torn tail and is
  cut off, and the cut is synced.
- **Why:** intact *entries* after the damage prove nothing, because pages of one
  unsynced write can reach the disk in any order. A later batch does, because it
  was only written after the earlier one was synced.
- **Limit:** damage inside the very last batch looks like a torn write even if
  it was acknowledged. Raft's other replicas still hold the data.
- macOS: std's `sync_data` and `sync_all` both use `F_FULLFSYNC`, so a sync is
  slow and real. Windows: directories cannot be synced through std, so a rename
  may be lost at power failure.

## D-024 — Linearizability checker: unknown outcomes and giving up (2026-12-25)

- **Decision:** a model returns every state an operation with unknown outcome
  could lead to (`step_unknown`); "never happened" is the search leaving it
  out. The search has a step limit, and hitting it is its own verdict
  (`GaveUp`), never a pass.
- **Why:** guessing an outcome would either hide bugs or invent them, and an
  exponential search needs a limit that cannot be mistaken for success.
- The chaos harness treats only explicit refusals (`TRYAGAIN no leader`,
  `MOVED`) as "did not happen"; any other error is unknown.

## D-025 — Client limits below the peer frame limit (2026-12-25)

- **Decision:** values are limited to 8 MiB and requests to 12 MiB (D-012 had
  64 MiB values). Takes effect with the networked server (M5).
- **Why:** a peer frame is at most 16 MiB, so a larger accepted write could
  never be replicated.

## D-026 — Chaos proxy and dashboard details (2026-12-25)

- A cut link swallows bytes; a stream that lost bytes is closed on heal rather
  than resumed in the middle of a frame.
- Node ports come from 20000-31999, below the ephemeral ranges, so the port of a
  killed node is not taken before it restarts.
- Workload keys rotate every 10 s to keep each checked history small; every key
  is read at the end to catch lost writes.
- The dashboard checks `Host` and `Origin` besides the `x-ferrokv-dashboard`
  header, because DNS rebinding defeats a loopback bind.

## D-027 — The server's Raft driver (2026-12-25)

- **Decision:** one dedicated thread owns the Raft core, storage and the KV
  store. It drains every queued event, persists with one fsync, then sends,
  applies and replies (group commit).
- **Timers:** election timeout 0.5 to 1 s and heartbeat every 50 ms, not the
  100 to 200 ms the core's defaults would give: an fsync blocks the driver, and
  several nodes may share one laptop disk.
- **Skipped ticks:** ticks missed during a slow fsync are dropped. That is safe
  for elections but would stretch a leader lease, so the server does not offer
  lease reads.
- **Error meaning:** `TRYAGAIN no leader` is sent only when the write certainly
  did not and will not happen; `UNKNOWN outcome unknown` covers timeouts, lost
  peer connections and entries skipped by a snapshot. The chaos checker depends
  on the difference.
- **Failed storage:** the driver stops and the process exits non-zero.
- **Alternatives:** storage on its own thread with overlapping fsyncs (more
  throughput, much harder to reason about); async tasks sharing the core behind
  a lock.

## D-028 — Two core bugs found by review, not by the simulator (2026-12-25)

- A partial snapshot survived the follower's own election and could block the
  next leader's older snapshot for good. Fixed: every term change clears it.
- With leases on, a voter that already knew the new term granted a vote inside
  the lease promise, which allowed a stale lease read. Fixed: the promise now
  covers equal terms too.
- **Lesson:** 10,000 green seeds only cover what the scenarios can reach. Both
  schedules are regression tests; the
  extended simulator finds the lease bug at random (3 of 40,000 seeds, first at
  12004) but not the snapshot bug (0 of 200,000). So scripted schedules stay
  next to the random runs, and a lease soak should use 100,000 seeds.

## D-029 — In-browser simulator (2026-12-25)

- **Decision:** `crates/sim-wasm` wraps the simulator with `wasm-bindgen`
  0.2.130 (0.2.131 was a day old), a wasm32-only dependency. The CLI version is
  read from the lockfile. CI builds the module and hands it to the deploy jobs;
  nothing generated is committed. No `wasm-opt`, to avoid another tool.
- **Replay:** the page has two scenarios of its own (`calm`, `faults`), so it
  shows the matching native command (`--example replay`) and the trace hash it
  must print, instead of a `FERROKV_SIM_SEED` test run. CI compares 32
  WebAssembly runs with native ones.
- **CSP:** the header rules for `/sim` and for everything else exclude each
  other, so each path gets exactly one policy without relying on how Vercel
  merges headers. `check_site.py` enforces it.

## D-030 — Nothing unsendable may enter the log; membership in the server (2026-12-25)

- **Found by review:** three 6 MiB keys expiring together made one 18.9 MB
  `ExpireDue` entry. It exceeded the 16 MiB peer frame, was dropped on every
  retry and stopped all commits for good, across leader changes.
- **Decision:** every command is encoded in one place that refuses anything over
  16 MiB minus 1 KiB. Expiry batches also stop at about 1 MiB of keys. Learner
  addresses are at most 259 bytes and clusters at most 16 members.
- Raft and client traffic to a peer have separate bounded queues, Raft first. A
  forwarded reply without room becomes an explicit error: `BUSY` for a read,
  `UNKNOWN` for a write, because the write did happen.
- `--peers` addresses override replicated ones, so each node can be given its
  own proxies. A new node starts with `--join`. Followers refuse `RAFT.*` admin
  commands and name the leader. Removed nodes idle.
- The KV store is 1,024 copy-on-write shards, so a snapshot is captured at once
  and encoded on a worker thread.

## D-031 — Snapshots are written off the driver thread, synced every 2 MiB (2026-12-25)

- **Decision:** compaction is split. A worker thread encodes, writes and syncs a
  uniquely named temp file; the driver only renames it and deletes the covered
  segments. If the leader's snapshot was installed meanwhile, the WAL epoch has
  changed and the finished file is discarded. The core hears about the
  compaction only after the rename.
- **Why every 2 MiB:** moving the write to another thread was not enough. With
  one large sync at the end, WAL syncs still took long (one run had a 1.4 s
  write and an election), probably because they wait behind it on the same disk.
  2 MiB was the best of 2, 8 and 32 MiB tried.
- **Effect** (256 MiB live, three nodes on one busy laptop, not a published
  benchmark): longest driver pause per snapshot from 443-689 ms to 55-108 ms.
- **Open:** a follower installing the leader's snapshot still does all of it on
  the driver thread.

## D-032 — The site moves to ferrokv.jagratarora.com (2026-12-25)

- **Decision:** the canonical address is https://ferrokv.jagratarora.com, a CNAME
  in Cloudflare (DNS only, so Vercel issues the certificate). The CI smoke
  check, canonical tags and docs use it (replaces the address in D-019).
- https://ferrokv.vercel.app keeps working as Vercel's own alias.

## D-033 — The home page opens with a live 3D cluster (2026-12-25)

- **Asked for by Jagrat:** a site that looks like no other, with 3D animation on
  the opening screen. This replaces the rule "no JavaScript outside `/sim`".
- **Decision:** the opening screen runs the same WebAssembly simulator as `/sim`
  and draws each node as a drop of ferrofluid ("ferro" is iron): the leader
  grows spikes, a killed node falls into a puddle, votes fly as white drops. The
  rest of the page is a log whose entries "commit" in the side rail when read.
- **Plain WebGL2, no 3D library:** `site/home/scene.js` is one sphere mesh and
  four small shaders, so there is no dependency to pin, vendor or audit.
- **Security:** `/` now has the same CSP as `/sim` (same-origin modules and
  WebAssembly only). Fonts are same-origin too: Anybody (OFL, Google Fonts v13,
  licence in `site/fonts/`).
- **Limits kept:** the text is complete without JavaScript or WebGL2; with
  "reduce motion" the scene stands still and changes only on a press; there is a
  Pause button; it stops off screen; a slow GPU gets fewer pixels.

## D-034 — /sim shares the 3D scene and scrolls past it (2026-12-25)

- **Asked for by Jagrat:** the simulator page animated, with parts appearing on
  scroll. The cluster stays pinned and turns with the scroll; controls, checks,
  logs, events and the replay command swing in beside it (below it on phones).
- `site/home/drops.js` turns a simulator state into the scene for both pages.
  The flat SVG diagram stays as the fallback without WebGL2.
- Only `sim.js` hides parts before they appear, so without it, or with "reduce
  motion", everything is simply there. A paused run comes to rest and stops
  drawing.

## D-035 — Acceptance on macOS and Linux only, not Windows (2026-12-26)

- **Decided by Jagrat:** there is no Windows machine any more. The Windows runs
  in the acceptance of M1, M5 and M9 are replaced by the same runs on macOS; CI
  covers Linux.
- **Evidence:** the full check on macOS (468 tests), `scripts/cluster.sh` with a
  write through the leader read back on all three nodes, and a 5-node, 300 s
  chaos run (seed 2, `docs/CHAOS.md`), all on 2026-12-26.
- **Consequence:** ferrokv is untested on Windows and must not be described as
  working there. The Windows scripts (D-010) stay in the repository, unmaintained.

## D-036 — The demo video is recorded by a script (2026-12-26)

- Everything on screen is a real run: the site, five server processes behind the
  dashboard, and commands with the output they printed. The chaos command was
  run beforehand and its report is shown; the video says "five minutes later".
- The voice is a local text-to-speech voice reading the captions, the music is
  generated by a script, and no third-party audio is used. The captions sit
  under the picture, so they never cover it.
- The file is served from the portfolio (`/videos/ferrokv-demo.mp4`) next to the
  other project videos. Only a poster image is in this repository.

## D-037 — Fuzz targets in a separate workspace (2026-12-26)

- **Decision:** `fuzz/` has its own workspace and lockfile, with `cargo-fuzz`
  0.13.2 (2026-06-09), `libfuzzer-sys` 0.4.13 (2026-06-04), `arbitrary` 1.5.0
  (2026-10-06) and `cc` 1.14.0 (2026-12-11). The age gate checks it too.
- **Why:** libFuzzer is C++. The rule against crates that need a C compiler
  stands for the main workspace, which never depends on `fuzz/`.
- **Toolchain:** the pinned 1.99.1 with `RUSTC_BOOTSTRAP=1` for the sanitizer
  flags, not nightly: the fuzzed code is then built by the shipped compiler.
- **WAL target:** its input describes records and the target adds correct
  checksums; random bytes would stop at the first checksum.
- **CI:** a workflow of its own, so that a finding does not block a site deploy.

## D-038 — Peer authentication with a shared secret and HMAC (2026-12-26)

- **Decision:** an optional secret from `--peer-secret-file`; a three-step
  handshake in which both nodes prove that they know it; then an HMAC-SHA-256
  tag on every frame. ARCHITECTURE §4.5 and §11 describe it, `auth.rs` holds it.
- **Why tags on every frame:** a proof at the start alone would let somebody on
  the path add frames to a connection that is already open.
- **Why a file:** command lines are visible to other users of the machine, and
  the node warns if the file is readable by them. At least 32 bytes, because
  guesses can be tested against a recorded handshake.
- **Off by default:** all ports are on loopback by default, and a cluster for a
  first try should need no setup. The node warns when it accepts peers beyond
  loopback without a secret.
- **Protocol version 2** (3 since D-039, 4 since D-040), with or without a secret, so all nodes of a cluster
  must be updated together. One benefit without a secret: a node counts a peer
  as connected only once the peer has accepted it.
- **Alternatives:** TLS needs a crypto provider with a C compiler (§11). The
  Noise protocol would add encryption but also more crates and key management.
- **Crates:** `hmac` 0.13.0 (2026-03-29) and `sha2` 0.11.3 (2026-11-30; 0.11.2
  was yanked), pure Rust. They bring in `digest`, `block-buffer`,
  `crypto-common`, `hybrid-array`, `typenum`, `ctutils` 0.4.9 and `cmov` 0.5.4.
  RustSec lists old problems in `sha2`, `ctutils` and `cmov`, all fixed in these
  versions.
- **Not measured:** the cost of the tags. The published benchmarks ran without a
  secret, before this change.

## D-039 — Joint consensus next to single-server changes (2026-12-26)

- **Decision:** `ConfChange::SetVoters` (`RAFT.SETVOTERS`) replaces any number of
  voters through a joint configuration. The single-server commands stay as they
  are: they need one log entry instead of two.
- **Representation:** `Membership` has a third set, `outgoing`, empty except
  during a joint change. All decisions go through `is_quorum` and
  `quorum_value`, which need both majorities while it is not empty.
- **The answer to the client** comes once the joint configuration has committed.
  From then on the change can only go forward, but the old voters are needed
  until the final configuration commits too; `outgoing` in `RAFT.STATUS` is
  empty then.
- **New voters must be caught-up learners**, as for `RAFT.PROMOTE`, so a change
  does not cost availability (thesis §4.2.1). Voters that are left out leave the
  cluster; they do not become learners.
- **Storage format 2:** configuration entries have a record kind of their own (4)
  and snapshots a new version byte. Format 1 is still read, checked with literal
  bytes and with a cluster stored by the previous build. Older builds cannot read
  format 2. Peer protocol version 3.
- **Found on the way:** the simulator's commit check used the configuration after
  a step. A leader that commits a joint configuration moves on to the final one
  in the same step, so the check missed an injected bug that ignored the old
  majority. It now uses the configuration from before the step.

## D-040 — Follower reads ask the leader for the index only (2026-12-26)

- **Decision:** with `--follower-reads`, a follower gets a confirmed read index
  from the leader and serves the read from its own state. The exchange is part of
  the Raft core, so the simulator tests it together with everything else.
- **Off by default.** Values no longer pass through the leader, but every read
  still costs it a confirmed round. Whether that pays off has not been measured.
  And with TTLs, several clocks then decide whether a key has expired: a key can
  be gone at one node and still there at another until the leader's `ExpireDue`
  is applied. Without TTLs, reads are linearizable as before.
- **With `--redirect`,** followers serve reads and redirect only writes.
- **Tested:** 10,000 simulator seeds with about 110,000 follower reads. A follower
  that trusts its own commit index fails at the first seed. A deposed leader that
  confirms reads alone was not caught in 3,000 random runs, so a scripted schedule
  covers it (`stale_reads.rs`).
- Peer protocol version 4.

## D-041 — Judge the chaos harness by the bugs it catches (2026-12-26)

- **Decision:** `docs/ANALYSIS.md` reports planted bugs next to the passing runs,
  including the one that was missed. The bugs were built in a throwaway copy, so
  the server has no switch that makes it unsafe in this way.
- **Missed:** a leader that does not confirm its reads, 0 of 7 runs. The first
  guess, that check-quorum hides it, was only half the answer: with check-quorum
  off too, 10 clients still missed it (0 of 3) and 40 caught it once (1 of 2).
  Few requests reach the deposed leader, and a write there blocks the client.
- **Left as it is:** the simulator catches this bug. Clients that stay on a
  deposed leader and only read would be the fix in the harness.
