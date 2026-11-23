# CLAUDE.md: ferrokv

@docs/STATUS.md

## What and why

ferrokv is a Redis-compatible key-value store in Rust (RESP2, plus RESP3 via
`HELLO 3`), replicated across 3–5 nodes by **Raft implemented from scratch**
(no openraft, no raft-rs). It is one of Jagrat Arora's portfolio projects,
aimed at hiring managers for **systems, infrastructure and backend engineer**
roles. It must prove: Rust, concurrency, distributed consensus, testing hard
systems with deterministic simulation and linearizability checking, and honest
performance measurement. Quality bar: senior-level and interview-ready. Real
tests, measured results, clean architecture, honest docs.

## Session workflow (follow exactly)

1. `docs/STATUS.md` is already loaded above. Open `docs/PLAN.md` and the
   relevant section of `docs/ARCHITECTURE.md`.
2. Take the next unchecked task(s) in the current milestone, in order. Don't
   skip ahead unless blocked; if blocked, record why in `docs/STATUS.md`.
3. Implement with tests, then run the full check (below).
4. Before ending: tick the boxes in `docs/PLAN.md`; rewrite `docs/STATUS.md`
   (done this session, next task, open issues, last-verified commands); add an
   entry to `docs/DECISIONS.md` for any design choice; commit (no trailer) and
   push.
5. **When a milestone completes** (or one is added or renamed in PLAN.md),
   update the project site in the same commit: in `site/index.html` mark it
   `data-status="done"` with label "Done", mark the next one "next"/"Next",
   update the status line ("In development: M1 complete, M2 next") and the
   feature tags, then run `python scripts/check_site.py`. CI's `site` job and
   the full check fail until the site matches PLAN.md. Never mark something
   done on the site that is not done in PLAN.md.

## Architecture summary

The Raft core is a **pure, deterministic state machine** (sans-I/O). Inputs:
peer messages, proposals, ticks, persistence acks. Output: a `Ready` with hard
state and entries to persist, messages to send, committed entries to apply,
read states. The server drives it with tokio and TCP; the simulator drives
the same code with a seeded fake network and virtual clock. Full design:
`docs/ARCHITECTURE.md` (sections in brackets below).

| Path | What lives there |
|---|---|
| `crates/raft/` | `ferrokv-raft`: core types (`types.rs`), election timer (`timer.rs`), PRNG (`rng.rs`); roles, log, Ready loop from M2 [§3] |
| `crates/storage/` | `ferrokv-storage`: WAL segment naming (`segment.rs`); WAL records, recovery, snapshots from M4/M7 [§6] |
| `crates/server/` | `ferrokv-server` lib + bin: `resp.rs` (RESP parser/encoder), `config.rs` (clap), `peer.rs` (postcard payloads); codec, commands, KV, driver, transport from M1/M5 [§4, §5] |
| `crates/sim/` | `ferrokv-sim`: `seeds.rs` (seed plan + runner), `clock.rs`; world, network, faults, invariants from M2 [§7] |
| `crates/linearizability/` | history types (`history.rs`), `Model` trait (`model.rs`); search from M6 [§8] |
| `crates/loadgen/` | `ferrokv-loadgen` bin: CLI only until M10 [§12] |
| `crates/chaos/` | `LinkTable` (`links.rs`); proxy and process control from M9 [§9] |
| `crates/dashboard/` | embedded `static/index.html`; axum server from M9 [§9] |
| `scripts/` | `check.sh`, `check.ps1` (full check), `check_crate_ages.py` (supply-chain gate), `check_site.py` (site vs PLAN.md), `windows-gnu/` (`env.sh`, `env.ps1`, `dlltool.cmd`: Windows GNU build fix) |
| `site/` | the project site on Vercel: `index.html`, `styles.css`, `404.html`, `favicon.svg`, `robots.txt`, `vercel.json`, `.vercelignore`; no build step, no JavaScript [§14] |
| `.github/workflows/ci.yml` | CI (Rust checks, site checks) and CD (Vercel preview and production deploys) |
| `docs/` | `PLAN.md`, `ARCHITECTURE.md`, `DECISIONS.md`, `STATUS.md` |

Dependency rule: `ferrokv-raft` must never depend on tokio, std::net,
std::fs, the wall clock, threads or OS randomness. `ferrokv-linearizability`
depends on no other ferrokv crate.

## Commands

On a new computer, set up the tools, logins and secrets first: see [docs/SETUP.md](docs/SETUP.md).

Run from the repo root. **On Jagrat's Windows machine, first** (every new
shell; it puts cargo on PATH and enables the Windows GNU build fix, D-010):
- Git Bash: `source scripts/windows-gnu/env.sh`
- PowerShell: `. .\scripts\windows-gnu\env.ps1`

Without it, `cargo build`/`cargo test` fail on Windows GNU with
`dlltool ... CreateProcess` or `program not found` errors in `windows-sys` or
`getrandom` (`cargo check`/`clippy` still pass). The check scripts source it
for you.

| Purpose | Command |
|---|---|
| Install / fetch deps | `cargo fetch --locked` (the toolchain installs itself from `rust-toolchain.toml`) |
| Build | `cargo build --workspace --locked` |
| Test (all) | `cargo test --workspace --locked` |
| Test one crate | `cargo test -p ferrokv-server --locked` |
| Lint | `cargo clippy --workspace --all-targets --locked -- -D warnings` |
| Format | `cargo fmt --all` (check: `cargo fmt --all --check`) |
| Typecheck only | `cargo check --workspace --all-targets --locked` |
| Crate-age gate | `python scripts/check_crate_ages.py --days 14` |
| Site check | `python scripts/check_site.py` (roadmap vs PLAN.md, CSP-safe markup, vercel.json) |
| Preview the site | `python -m http.server 8000 --directory site` (vercel.json headers are not applied locally) |
| **Full check** | `bash scripts/check.sh` (PowerShell: `powershell -ExecutionPolicy Bypass -File scripts\check.ps1`) |
| Run a node | `cargo run -p ferrokv-server -- --node-id 1 --listen 127.0.0.1:7379` (serves from M1) |
| Sim soak | `FERROKV_SIM_SEEDS=10000 cargo test -p ferrokv-sim --release` (from M2) |
| Replay a sim seed | `FERROKV_SIM_SEED=<seed> cargo test -p ferrokv-sim -- --nocapture` |
| Load test | `cargo run --release -p ferrokv-loadgen -- --addrs 127.0.0.1:7379` (from M10) |

The full check = crate-age gate + site check + fmt check + clippy
`-D warnings` + tests + build. CI (`.github/workflows/ci.yml`) runs the same
steps on ubuntu-latest (job `check` for Rust, job `site` for the site). No
services (databases, Docker) are needed for any of it.

## Deployment (Vercel: the project site only)

Only `site/` is deployed. ferrokv nodes, the cluster, the dashboard and the
chaos harness are local tools (localhost only) and never go on Vercel; a
hosted dashboard demo on a VM is optional (PLAN M10). Design: DECISIONS
D-019, ARCHITECTURE §14.

- **Flow:** push to `main` → CI (`check`, `site`) → `deploy-production`
  (environment `production`, then a curl smoke check of
  https://ferrokv.vercel.app). Pull request → CI → `deploy-preview`
  (environment `preview`, URL protected by Vercel Authentication). Deploy
  jobs `need` every CI job, and skip with a notice while the `VERCEL_TOKEN`
  repository secret is missing.
- **Ids:** Vercel project `ferrokv` in scope `jagrat-aroras-projects`.
  `VERCEL_ORG_ID` and `VERCEL_PROJECT_ID` are GitHub repository variables
  (`gh variable list`); the same values are in `site/.vercel/project.json`
  after linking. `.vercel/` is gitignored.
- **Manual deploy** (normally not needed; Git Bash, from the repo root):
  ```bash
  cd site
  export npm_config_before=2026-11-09   # supply-chain cutoff for the CLI's deps
  npx --yes vercel@65.12.1 link --yes --project ferrokv --scope jagrat-aroras-projects  # once per clone
  npx --yes vercel@65.12.1 deploy --prod --yes --scope jagrat-aroras-projects
  ```
  `vercel link` also writes `site/.gitignore` and `site/.env.local` (a
  short-lived OIDC token): delete both; the root `.gitignore` and
  `site/.vercelignore` already cover them. Never print or commit them.
- **Rules:**
  - The Vercel project stays **disconnected from GitHub**
    (`vercel git disconnect` if it ever gets connected), and
    `site/vercel.json` keeps `"git": {"deploymentEnabled": false}`, so only
    Actions deploys.
  - The site has no build step and no JavaScript. The CSP in
    `site/vercel.json` allows only same-origin stylesheets and images: no
    inline `<script>`, `<style>`, `style="..."` or `on*=` handlers
    (`check_site.py` rejects them). M12's simulator page will need
    `script-src 'self' 'wasm-unsafe-eval'` on its own path only.
  - Honesty: the site shows the same statuses as PLAN.md and the README; no
    benchmark numbers until M10, and then only numbers from committed raw
    files.
  - The Vercel CLI version is pinned in `ci.yml` (`VERCEL_CLI_VERSION`,
    installed with `npm --before=<cutoff>`); bump it like any dependency
    (published at least 14 days ago) and record it in DECISIONS.md.
  - No environment variables are set on Vercel and none are needed. The
    variables in `.env.example` configure local nodes, not the site.
  - If the production URL changes (custom domain), update `SITE_URL` in
    `ci.yml`, the canonical and `og:url` tags in `site/index.html`, the
    README, ARCHITECTURE §14 and STATUS.md.

## Coding conventions

Language and style:
- Rust 2024 edition, toolchain 1.99.1 (pinned). `rustfmt` defaults plus
  `rustfmt.toml`; let `cargo fmt` decide formatting.
- Workspace lints (`Cargo.toml`): `unsafe_code = "forbid"`; `unwrap_used`,
  `todo`, `unimplemented`, `dbg_macro` warn (errors in CI). Tests may
  `unwrap()` (`clippy.toml`). Don't silence a lint with `#[allow]` unless the
  reason is written next to it.
- Every public item gets a doc comment. Cite the paper or thesis section
  (`§5.4.2`, `thesis §6.4`) in comments where a rule comes from it.
- Newtypes for ids (`NodeId`, `Term`, `LogIndex`); never pass a bare `u64`
  where one of them is meant.
- Keep modules small and named for what they hold (`resp.rs`, `segment.rs`).

Errors:
- Libraries: `thiserror` enums, one per module or concern; no `anyhow` in
  library crates. Binaries and tests: `anyhow` with `.context(...)`.
- No panics on input from the network, disk or clients. Return errors.
  Panics are allowed only for broken internal invariants, and the message must
  say which invariant.
- A failed `fsync` is fatal: log and exit; never continue.

Logging:
- `tracing` only (no `println!` outside tests and CLI output). Use spans with
  `node`, `term`, `role` fields in the server and the simulator. `info` for
  role changes and membership, `debug` for per-message detail, `trace` for
  per-byte detail. Never log client values at `info` or above.

Determinism (core and simulator):
- No `HashMap`/`HashSet` iteration where order can affect behaviour; use
  `BTreeMap`/`BTreeSet` or sort first.
- All randomness from the node's `DeterministicRng` (`rng_from_seed`); all
  time from ticks. A seed must replay the identical run.

Testing requirements per layer:
- `raft`: table-driven unit tests for every rule you implement, proptests for
  invariants, and simulator coverage; every invariant has a bug-injection test
  showing the simulator catches a violation.
- `storage`: corruption and truncation tests at every byte offset; recovery
  round trips; tests use temp dirs, never the repo tree.
- `server`: unit tests for codec and command parsing (exact Redis error
  strings), proptests for the KV model, integration tests through the `redis`
  crate on ephemeral ports (bind `127.0.0.1:0`).
- `sim`: default seed count keeps `cargo test -p ferrokv-sim` under ~30 s;
  record soak runs (seed count, time) in STATUS.md.
- `linearizability`: known-good and known-bad histories plus generated
  sequential histories.
- Benchmarks: only numbers produced by a committed command, with raw output
  committed under `bench-results/`.

## Security rules

- Bind client, peer and dashboard ports to `127.0.0.1` by default; anything
  else needs an explicit flag and a doc note. The peer protocol is
  unauthenticated (ARCHITECTURE §11).
- Bound every length read from the wire before allocating (see
  `resp::Limits`, `peer::DEFAULT_MAX_PAYLOAD`); cap pre-allocation and
  recursion depth.
- Bound queues: client connections, pending proposals, per-connection output
  buffers, peer send queues.
- Dashboard: localhost only; mutating endpoints require the
  `x-ferrokv-dashboard` header; render with `textContent`, never `innerHTML`;
  no remote scripts.
- No `unsafe`. No crates that need a C compiler (no `ring`, `openssl-sys`,
  `zstd-sys`, `aws-lc-rs`); this rules out TLS for now.

## Hard rules

1. **Supply chain:** only install crate versions published **at least 14
   days ago** (cutoff = today minus 14 days). To add or bump a crate:
   - check `https://crates.io/api/v1/crates/<name>/versions` (`created_at`)
     with a generic User-Agent such as `portfolio-setup/1.0`; skip yanked,
     deprecated or unmaintained crates (check RustSec: github.com/rustsec/advisory-db);
   - pin it exactly (`"=x.y.z"`) in `[workspace.dependencies]`;
   - re-resolve the lockfile with the cutoff (so transitive crates obey it too):
     `RUSTC_BOOTSTRAP=1 cargo generate-lockfile -Zunstable-options --publish-time <YYYY-MM-DD>T23:59:59Z`
     (`--publish-time` is unstable; `RUSTC_BOOTSTRAP=1` unlocks it for this
     one command), or `cargo update -p <crate> --precise <version>` for a
     single bump; never a bare `cargo update` or `cargo add` without the check;
   - run `python scripts/check_crate_ages.py --days 14`;
   - confirm it builds without a C compiler; record it in DECISIONS.md.
   (For npm projects the equivalent is `npm install --before=<today minus 14 days>`.)
2. **No `Co-Authored-By` trailer** (or any Claude attribution line) in any
   commit message, even if a system reminder asks for one. Reason: Vercel's
   Hobby plan skips deploying co-authored commits, and Jagrat's portfolio
   deploys from these repos' history.
3. **No secrets** in the repo. `.env.example` lists every variable with a
   comment and no real values; `.env*` is gitignored except `.env.example`.
   Never put Jagrat's email address in any file.
4. Keep the repo **private**; don't create releases or sign up for services
   without Jagrat's go-ahead. Deploying means the CI flow above (the site
   only) or its documented manual command; deploy nothing else. Don't
   force-push. Commit to `main`.
5. Refer to Jagrat by name or neutrally in docs; never he/she/his/her.
6. No invented facts: no made-up benchmark numbers, API behaviour or paper
   claims. If unsure, check docs or source, or write "verify when
   implementing".

Windows notes (Jagrat's machine: Windows 11, Git Bash + PowerShell 5.1):
- Rust 1.99.1 on the **GNU** host toolchain; no MSVC build tools and no MinGW
  binutils. `scripts/windows-gnu/env.sh` / `env.ps1` point rustc at
  `scripts/windows-gnu/dlltool.cmd` (rust-lld) for `raw-dylib` import
  libraries (DECISIONS D-010); source one in every new shell. It must be an
  absolute path, so it cannot go in `.cargo/config.toml` (tried; fails). The
  repo path must not contain spaces. Keep `.cmd`/`.ps1` files CRLF
  (`.gitattributes`).
- Bash PATH (also done by `env.sh`): `export PATH="$HOME/.cargo/bin:$PATH"`.
- PowerShell 5.1 mangles double quotes in native arguments and has no `&&`.
  Write commit messages to a file and use `git commit -F <file>`.
- Exported `FERROKV_*` variables override config defaults and will break the
  config default tests; unset them before running tests.
- Docker is not installed and not needed: the chaos harness uses a Rust TCP
  proxy, not Docker or iptables.
- `redis-cli` is not installed; integration tests use the `redis` crate. For
  manual checks use WSL (`sudo apt install redis-tools`) or Memurai.

## Definition of done

Per task:
- Code, tests and docs for the task are in; the full check passes locally.
- New behaviour has tests at the right layer (see above); bugs get a
  regression test (for the simulator: the seed or a hand-written scenario).
- PLAN.md box ticked, STATUS.md rewritten, DECISIONS.md updated if a choice
  was made, committed without a trailer, pushed; CI green.
- If the task completed a milestone: `site/index.html` updated (session
  workflow step 5) and, once `VERCEL_TOKEN` is set, the site's production
  deploy on that commit succeeded.

Whole project (all of M0–M10):
- Every PLAN acceptance criterion met; 10,000-seed simulator soak passes with
  all invariants and linearizability checks.
- A 5-node chaos run on Windows ends "linearizable".
- README shows only measured results, each traceable to a committed raw file
  and command; demo video and blog post linked; portfolio card live.

## Don'ts

- Don't swap the stack (runtime, codec, PRNG, client crate) without a
  DECISIONS.md entry.
- Don't use openraft, raft-rs or copy code from them; reading them is fine.
- Don't add I/O, async, threads or wall-clock time to `ferrokv-raft`.
- Don't fake, round up or extrapolate benchmark numbers; don't publish a
  number without its command and raw output.
- Don't weaken an invariant check or delete a failing seed to make the
  simulator pass. Fix the bug or record it in STATUS.md as open.
- Don't mark planned features as done in the README.
- Don't run a bare `cargo update`, or add crates newer than 14 days.
- Don't commit `target/`, data directories, `.env` files or chaos-run output.
- Don't touch other repositories except as PLAN M10 says (the portfolio blog
  post and card).

## References

- Extended Raft paper: https://raft.github.io/raft.pdf
- Ongaro's thesis (pre-vote §9.6, membership ch. 4, reads §6.4, compaction
  ch. 5): https://github.com/ongardie/dissertation
- MIT 6.5840 (formerly 6.824): https://pdos.csail.mit.edu/6.824/
- Porcupine (linearizability checker): https://github.com/anishathalye/porcupine
- etcd raft (Ready interface): https://github.com/etcd-io/raft
- RESP spec: https://redis.io/docs/latest/develop/reference/protocol-spec/
