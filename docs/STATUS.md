# Status

**Current milestone:** M1 (single-node KV over RESP, with TTLs). M0 is complete.
**Live:** project site https://ferrokv.vercel.app (Vercel project `ferrokv`;
static `site/`). ferrokv itself runs locally only (D-019).

## Last session (2026-11-23): project site and CD to Vercel
- `site/`: static HTML + CSS (no build, no JS) explaining ferrokv, with an
  inline-SVG architecture, testing approach, roadmap, run-locally steps;
  CSP and security headers in `site/vercel.json`; Git deploys off.
- `ci.yml`: new `site` job (`scripts/check_site.py`: roadmap vs PLAN.md,
  CSP-safe markup); `vercel-token` gate; `deploy-preview` (PRs) and
  `deploy-production` (main, with smoke check), both after every CI job.
- Vercel project `ferrokv` created, not connected to GitHub; repo variables
  `VERCEL_ORG_ID`, `VERCEL_PROJECT_ID` set. PLAN: M12 (in-browser Raft
  simulator) added; M10 deployment section reshaped.

## Next task (exact)
PLAN M1, task 1: `RespCodec` in `crates/server/src/resp.rs` (or `codec.rs`)
implementing `tokio_util::codec::{Decoder, Encoder}` over `resp::parse` and
`resp::encode`; protocol errors reply `-ERR Protocol error: ...` and close;
tests that split input at every byte.

## Open issues / blockers
- First production deploy not done yet: the CLI deploy was not permitted in
  the setup session. Until it (or the first Actions deploy) runs, the live
  URL returns 404. Verify the alias really is `ferrokv.vercel.app`.
- Verify when implementing: `redis-cli -c` and `-MOVED` (M6); RESP3 (M1).

## Jagrat must do / decide
- Create a Vercel token and add it as the `VERCEL_TOKEN` repo secret
  (deploy jobs skip with a notice until then).
- Optional: `redis-cli` via WSL or Memurai for manual checks (M1).

## Last verified (2026-11-23)
- `python scripts/check_site.py`: ok (13 milestones); local `vercel build
  --prod` in `site/`: ok; page checked at 390 px and desktop, light + dark.
- CI on 057fb05: `check`, `site`, `vercel-token` green; both deploy jobs
  skipped with the "VERCEL_TOKEN not set" notice. Rust code unchanged.
