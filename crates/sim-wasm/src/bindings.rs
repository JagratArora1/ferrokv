//! What JavaScript sees. Seeds are `BigInt`s; node ids are plain numbers.

use wasm_bindgen::prelude::*;

/// See [`crate::Sim`].
#[wasm_bindgen]
#[derive(Debug)]
pub struct Sim(crate::Sim);

#[wasm_bindgen]
impl Sim {
    /// Starts the run of `seed` with `nodes` nodes under `scenario`.
    #[wasm_bindgen(constructor)]
    pub fn new(seed: u64, nodes: u32, scenario: &str) -> Result<Sim, JsError> {
        let scenario = scenario.parse()?;
        Ok(Self(crate::Sim::new(seed, nodes.into(), scenario)?))
    }

    /// Handles the next `n` events; `false` once an invariant is broken.
    pub fn step(&mut self, n: u32) -> bool {
        self.0.step(n)
    }

    /// Runs for `ms` virtual milliseconds; `false` once an invariant is
    /// broken.
    pub fn run_for(&mut self, ms: u32) -> bool {
        self.0.run_for(ms)
    }

    /// Crashes a node.
    pub fn kill(&mut self, node: u32) -> Result<(), JsError> {
        Ok(self.0.kill(node.into())?)
    }

    /// Restarts a node from its simulated disk.
    pub fn restart(&mut self, node: u32) -> Result<(), JsError> {
        Ok(self.0.restart(node.into())?)
    }

    /// Cuts the link between two nodes.
    pub fn partition(&mut self, a: u32, b: u32) -> Result<(), JsError> {
        Ok(self.0.partition(a.into(), b.into())?)
    }

    /// Restores every link.
    pub fn heal(&mut self) {
        self.0.heal();
    }

    /// Sends a write to `node`.
    pub fn propose(&mut self, node: u32, key: u32) -> Result<(), JsError> {
        self.0.propose(node.into(), key.into())?;
        Ok(())
    }

    /// The whole visible state as JSON, see [`crate::state::State`].
    pub fn state(&self) -> Result<String, JsError> {
        Ok(serde_json::to_string(&self.0.state())?)
    }
}
