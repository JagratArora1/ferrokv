# Status

**Milestones:** M0, M2, M3 done. M1 built, waiting on a manual `redis-cli`
session. M4 to M9 and M12 in progress in parallel (D-020).
**Live:** project site https://ferrokv.vercel.app (Vercel project `ferrokv`;
static `site/`). ferrokv itself runs locally only (D-019).

## This session (2026-12-25, still running)
Merged to `main`: Raft core (elections, replication, ReadIndex, lease reads,
snapshots), deterministic simulator with bug injection, WAL and snapshot
storage, single-node RESP server, linearizability checker, load generator,
chaos harness and dashboard (both run only against stand-in nodes so far).
In work on branches: networked server (M5 to M7), membership changes (M8),
simulator scenarios for reads and compaction, in-browser simulator (M12).

## Next task (exact)
Merge the networked server (M5), then run `ferrokv-chaos` against real nodes.

## Open issues / blockers
- M5 and M9 acceptance needs runs on Windows; CI covers Linux only.
- Verify when implementing: `redis-cli -c` and `-MOVED` (M6).

## Jagrat must do / decide
- Run the `redis-cli` session in `docs/COMPAT.md` (closes M1).
- Custom domain ferrokv.jagratarora.com: add it to the Vercel project `ferrokv`, then
  add the CNAME Vercel shows in Cloudflare (DNS only).

## Last verified (2026-12-25, macOS arm64)
- Every step of the full check on merged `main`: green.
- Soak, three parallel processes over seeds 0:3334, 3334:3333, 6667:3333:
  `FERROKV_SIM_SEED_START=<s> FERROKV_SIM_SEEDS=<n> cargo test --release -p ferrokv-sim --locked --test scenarios -- --nocapture survive`:
  10,000 seeds pass elections and replication, about 4 s wall time.
