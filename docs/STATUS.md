# Status

**Milestones:** all done, M0 to M12.
**Live:** project site https://ferrokv.jagratarora.com and the in-browser simulator
at `/sim` (Vercel project `ferrokv`, DNS on Cloudflare; static `site/`). ferrokv itself runs
locally only (D-019).

## Last session (2026-12-25 and 26)
Built and merged M1 to M9 and the M12 simulator page, measured the first M10
benchmarks (`docs/BENCHMARKS.md`), and published the blog post and portfolio card. All branches are
merged. README: dashboard GIF, diagram and "What I learned". New site design with a 3D opening screen (D-033). Choices: DECISIONS
D-020 to D-034. `/sim` now has the 3D cluster and animates on scroll (D-034).
The manual `redis-cli` session is done (`docs/COMPAT.md`). Windows runs dropped
(D-035), which closes M1, M5 and M9. Demo video recorded (D-036)
and live on the portfolio. The repository is public since 2026-12-26.

M11: fuzzing (D-037), then peer authentication with `--peer-secret-file`
(D-038), then joint consensus with `RAFT.SETVOTERS` (D-039), then follower reads
with `--follower-reads` (D-040), then the analysis of the chaos runs with planted
bugs (`docs/ANALYSIS.md`, D-041). Peer protocol version 4 and storage format 2: nodes of older builds are refused; their data is
still read.

## Next task (exact)
None planned. Ideas, none of them started: chaos clients that keep reading from a
deposed leader (D-041), paused processes as a fault, the optional hosted
dashboard demo (PLAN M10).

## Open issues
- The chaos harness rarely notices a leader that does not confirm its reads
  (D-041). The simulator covers that bug.
- Untested on Windows, by decision (D-035).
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
Nothing.

## Last verified (2026-12-26, macOS arm64)
- Every step of the full check: green (498 tests).
- `scripts/fuzz.sh`, 60 s per target: no finding (`docs/FUZZING.md`). The `peer`
  target again with the new handshake frames, 791,622 inputs: no finding.
- Chaos with a peer secret, 5 nodes, 60 s, seeds 41, 42, 43: linearizable.
- Soak: 10,000 seeds of every scenario pass (301 s, next to fuzzing and a build).
  Joint changes: 5,556 in those 10,000 seeds. With
  the old majority ignored, the soak fails at seed 10.
- Follower reads in the simulator, 10,000 seeds: pass, about 110,000 reads served by
  followers. Chaos with follower reads and a peer secret, seeds 51, 52, 53:
  linearizable.
- Data of the previous build (5 nodes, snapshots) starts with this one, and
  `RAFT.SETVOTERS 1 2 3` shrinks that cluster.
- Four real nodes, one with another secret and one with none: only the two with
  the same secret connected.
- Chaos, 5 nodes, 300 s, seed 3, peer secret and follower reads: linearizable,
  41,893 operations. 60 s with 40 clients, seeds 61 and 62: linearizable.
- Planted bugs under the chaos harness: two of three caught (`docs/ANALYSIS.md`).
- Chaos, 5 nodes, 300 s, seed 2: linearizable, 48,741 operations.
- `scripts/cluster.sh`: a write through the leader is read back on all three nodes.

From 2026-12-25:
- Soak: 10,000 seeds in each of 10 scenarios pass (three parallel processes,
  128 s); 100,000 seeds of `leases_survive_uneven_elections` pass (413 s).
- Chaos, 5 nodes, 300 s, seed 1: linearizable, 39,770 operations, no snapshots
  taken. 60 s runs with snapshots (seeds 31, 32, 33): linearizable.
- Live `/sim` in headless Chrome: a killed leader is replaced, a write to a cut-off
  leader never commits and is discarded after healing, all checks hold. WASM size
  317,417 bytes (109,586 gzipped).
