//! Replays a run of the `/sim` page natively and prints its trace hash.
//!
//! `FERROKV_SIM_SEED=7 cargo run -p ferrokv-sim-wasm --example replay -- \
//!    --nodes 5 --scenario calm --events 4000`
//!
//! `--events` is the event count the page shows. The run stops there, so the
//! hashes must be equal. Without `--events` it runs for 5 virtual seconds.

use anyhow::{Context, Result, bail};
use ferrokv_sim::seeds::{SEED_VAR, SeedPlan};
use ferrokv_sim_wasm::{Scenario, Sim};

fn main() -> Result<()> {
    let (mut nodes, mut scenario, mut events) = (5, Scenario::Calm, None);
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let value = args
            .next()
            .with_context(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--nodes" => nodes = value.parse().context("--nodes")?,
            "--scenario" => scenario = value.parse()?,
            "--events" => events = Some(value.parse::<u64>().context("--events")?),
            _ => bail!("unknown option {flag}"),
        }
    }
    // One seed from FERROKV_SIM_SEED, or a range as in the simulator's tests.
    for seed in SeedPlan::from_env(1)
        .with_context(|| format!("reading {SEED_VAR}"))?
        .seeds()
    {
        let mut sim = Sim::new(seed, nodes, scenario)?;
        match events {
            Some(events) => while sim.world().event_count() < events && sim.step(1) {},
            None => {
                sim.run_for(5_000);
            }
        }
        let state = sim.state();
        println!(
            "seed={seed} nodes={nodes} scenario={} events={} time={}ms trace_hash={}",
            state.scenario, state.events, state.now, state.hash
        );
        if let Some(violation) = state.violation {
            bail!("{} violated: {}", violation.kind, violation.detail);
        }
    }
    Ok(())
}
