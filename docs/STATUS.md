# Status

**Current milestone:** M1 (single-node KV over RESP, with TTLs). M0 is complete.

## Last session (2026-11-23): M0 setup
- Created the workspace: `raft`, `storage`, `server`, `sim`, `linearizability`,
  `loadgen`, `chaos`, `dashboard`; toolchain pinned to 1.99.1; lints; CI.
- Pinned M1–M2 deps (all published on or before 2026-11-09); lockfile built
  with `--publish-time`; `scripts/check_crate_ages.py` passes.
- Real code so far: RESP2 parser/encoder with limits (`server/src/resp.rs`),
  config, postcard payload codec, id types, election timeout, seed runner,
  history types, link table. 53 tests, all passing.
- Fixed the Windows GNU build of `raw-dylib` crates without MinGW binutils
  (`scripts/windows-gnu/`, DECISIONS D-010): source `env.sh` / `env.ps1`
  in every shell before `cargo build`/`test`.

## Next task (exact)
PLAN M1, task 1: `RespCodec` in `crates/server/src/resp.rs` (or `codec.rs`)
implementing `tokio_util::codec::{Decoder, Encoder}` over `resp::parse` and
`resp::encode`; protocol errors reply `-ERR Protocol error: ...` and close;
tests that split input at every byte.

## Open issues / blockers
- None blocking. Verify when implementing: `redis-cli -c` handling of
  `-MOVED` from a non-cluster server (M6); RESP3 reply types clients need (M1).

## Jagrat must do / decide
- Nothing required for M1. No accounts, keys or Docker are needed.
- Optional, for manual checks: install `redis-cli` via WSL
  (`wsl --install`, then `sudo apt install redis-tools`) or Memurai.
- Optional: install MinGW-w64 binutils (e.g. MSYS2) if a crate ever needs
  real `dlltool`/`as`; then the D-010 workaround can go.

## Last verified commands (Windows 11, GNU toolchain, fresh clone)
- `python scripts/check_crate_ages.py --days 14`: ok
- `cargo fmt --all --check`: ok
- `cargo clippy --workspace --all-targets --locked -- -D warnings`: ok
- `cargo test --workspace --locked`: ok (53 passed)
- `cargo build --workspace --locked`: ok
