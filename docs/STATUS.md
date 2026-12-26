# Status

**Milestones:** M0, M2, M3, M4, M6, M7, M8, M12 done. M1, M5, M9 and M10 are
built, with the open checks below.
**Live:** project site https://ferrokv.jagratarora.com and the in-browser simulator
at `/sim` (Vercel project `ferrokv`, DNS on Cloudflare; static `site/`). ferrokv itself runs
locally only (D-019).

## Last session (2026-12-25 and 26)
Built and merged M1 to M9 and the M12 simulator page, measured the first M10
benchmarks (`docs/BENCHMARKS.md`), and published the blog post and portfolio card. All branches are
merged. README: dashboard GIF, diagram and "What I learned". New site design with a 3D opening screen (D-033). Choices: DECISIONS
D-020 to D-034. `/sim` now has the 3D cluster and animates on scroll (D-034).
The manual `redis-cli` session is done (`docs/COMPAT.md`).

## Next task (exact)
One session on Windows closes M1, M5 and M9 if it passes: the full check
(`scripts/check.ps1`), the 3-node cluster and the chaos run. Then M10: record
the demo video and link it from the site.

## Open issues
- M1, M5 and M9 acceptance needs runs on Windows; so far macOS and Linux CI only.
- GitHub Actions is blocked by billing until after 2026-12-31 (said by Jagrat).
  The deploy job of run 51815825773 (d163543) was refused, so that commit was
  deployed by hand. Until the reset, run the full check locally; afterwards
  confirm that CI and the deploy are green.
- An fsync blocks the Raft driver thread. A disk stall longer than the election
  timeout (500 ms by default) can cost the leader its role; clients then see
  `TRYAGAIN` or `UNKNOWN`. CI run 51801006758 hit this in a test that used
  200 ms; that test now uses a longer timeout.
- A follower installs a received snapshot on the driver thread (D-031).
- If the snapshot worker panics, that node takes no more snapshots.

## Jagrat must do / decide
- On Windows: the full check (M1), the 3-node cluster (M5) and the 5-node, 300 s
  chaos run (M9, command in `docs/CHAOS.md`).
- Record the demo video (`docs/DEMO-SCRIPT.md`).

## Last verified (2026-12-25, macOS arm64)
- Every step of the full check: green.
- Soak: 10,000 seeds in each of 10 scenarios pass (three parallel processes,
  128 s); 100,000 seeds of `leases_survive_uneven_elections` pass (413 s).
- Chaos, 5 nodes, 300 s, seed 1: linearizable, 39,770 operations, no snapshots
  taken. 60 s runs with snapshots (seeds 31, 32, 33): linearizable.
- Live `/sim` in headless Chrome: a killed leader is replaced, a write to a cut-off
  leader never commits and is discarded after healing, all checks hold. WASM size
  317,417 bytes (109,586 gzipped).
