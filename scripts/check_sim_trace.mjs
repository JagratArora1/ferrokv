// The page's promise: a seed gives the same run in the browser as natively.
// Runs the generated site/sim/pkg (the files that get deployed) under Node and
// compares its trace hashes with `--example replay` of ferrokv-sim-wasm.
// Called by scripts/build_sim_site.sh, which builds both sides first.

import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const root = new URL("../", import.meta.url);
const { initSync, Sim } = await import(new URL("site/sim/pkg/ferrokv_sim_wasm.js", root));
initSync({ module: readFileSync(new URL("site/sim/pkg/ferrokv_sim_wasm_bg.wasm", root)) });

const target = process.env.CARGO_TARGET_DIR ?? fileURLToPath(new URL("target", root));
const replay = ["replay", "replay.exe"]
  .map((name) => `${target}/debug/examples/${name}`)
  .find((path) => existsSync(path));
if (!replay) throw new Error("build it first: cargo build -p ferrokv-sim-wasm --example replay");

const SEEDS = [0n, 1n, 2n, 3n, 7n, 42n, 1234567890123456789n, 2n ** 64n - 1n];
let compared = 0;
const seen = new Set();
for (const scenario of ["calm", "faults"]) {
  for (const nodes of [3, 5]) {
    for (const seed of SEEDS) {
      const sim = new Sim(seed, nodes, scenario);
      // Uneven slices, like animation frames.
      for (let ms = 0; ms < 4000; ms += 17) sim.run_for(17);
      sim.step(5);
      const state = JSON.parse(sim.state());
      sim.free();
      if (state.violation) throw new Error(`seed ${seed}: ${JSON.stringify(state.violation)}`);
      const args = ["--nodes", nodes, "--scenario", scenario, "--events", state.events];
      const line = execFileSync(replay, args.map(String), {
        encoding: "utf8",
        env: { ...process.env, FERROKV_SIM_SEED: String(seed) },
      }).trim();
      if (!line.includes(` events=${state.events} `) || !line.endsWith(`trace_hash=${state.hash}`)) {
        console.error(`MISMATCH\n  wasm:   ${state.events} events, hash ${state.hash}\n  native: ${line}`);
        process.exit(1);
      }
      seen.add(state.hash);
      compared += 1;
    }
  }
}
if (seen.size !== compared) throw new Error("different runs share a hash; the comparison proves nothing");
console.log(`${compared} runs: every WebAssembly trace hash equals the native one`);
