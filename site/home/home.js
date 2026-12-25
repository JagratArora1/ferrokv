// The home page: the opening screen is ferrokv's real Raft core, compiled to
// WebAssembly and shown as five drops of ferrofluid. This file runs the
// simulator, moves the drops to match its state, and keeps the log at the side
// of the page. Without JavaScript or WebGL2 the page is complete without it.

import { createDrops, leaderOf } from "/home/drops.js";

const $ = (id) => document.getElementById(id);
const still = matchMedia("(prefers-reduced-motion: reduce)");
const NODES = 5;
const MAJORITY = 3;
const SPEED = 0.12; // virtual seconds per second, so that messages can be seen

function setText(element, text) {
  if (element.textContent !== text) element.textContent = text;
}

// ---- The log at the side: reading a section commits its entry ---------------

function trackReading() {
  const links = [...document.querySelectorAll(".rail ol a")];
  const sections = links.map((link) => $(link.hash.slice(1)));
  let waiting = false;
  let current = -1;
  const update = () => {
    waiting = false;
    const line = innerHeight * 0.55;
    let now = 0;
    sections.forEach((section, i) => {
      if (section.getBoundingClientRect().top < line) now = i;
    });
    if (scrollY + innerHeight > document.documentElement.scrollHeight - 4) now = sections.length - 1;
    if (now === current) return;
    current = now;
    links.forEach((link, i) => {
      link.classList.toggle("committed", i <= now);
      if (i === now) link.setAttribute("aria-current", "true");
      else link.removeAttribute("aria-current");
    });
    const rail = links[0].closest("ol");
    if (rail.scrollWidth > rail.clientWidth) rail.scrollTo({ left: links[now].offsetLeft - 60, behavior: still.matches ? "auto" : "smooth" });
  };
  addEventListener("scroll", () => {
    if (!waiting) {
      waiting = true;
      requestAnimationFrame(update);
    }
  }, { passive: true });
  addEventListener("resize", update);
  update();
}

// ---- The cluster ----------------------------------------------------------------

async function startCluster() {
  const hero = $("top");
  const canvas = $("stage");
  const { default: init, Sim } = await import("/sim/pkg/ferrokv_sim_wasm.js");
  await init();

  const sim = new Sim(BigInt(crypto.getRandomValues(new Uint32Array(1))[0]), NODES, "calm");
  let state;
  const read = () => { state = JSON.parse(sim.state()); };
  const leader = () => leaderOf(state);
  const settle = () => {
    for (let i = 0; i < 400; i++) {
      sim.run_for(10);
      read();
      if (leader()) break;
    }
  };
  settle(); // visitors arrive at a working cluster

  const drops = createDrops({
    canvas,
    orbs: $("orbs"),
    lens(width, height) {
      const aspect = width / height;
      return width > 900 && aspect > 1
        ? { distance: 11.6 * Math.max(1, 1.5 / aspect), shift: [0.42, -0.24] }
        : { distance: 11.5 * Math.max(1, 0.75 / aspect), shift: [0, -0.14] };
    },
    onPress: (id) => act(() => (state.nodes[id - 1].role === "down" ? sim.restart(id) : sim.kill(id))),
  });
  drops.build(state);

  function words() {
    const lead = leader();
    const up = state.nodes.filter((n) => n.role !== "down").length;
    drops.label(state);
    if (lead) setText($("state"), `Node ${lead.id} leads term ${lead.term}. ${up} of ${NODES} nodes are up.`);
    else if (up < MAJORITY) setText($("state"), `Only ${up} of ${NODES} nodes are up. Without a majority nobody can lead, and no write is accepted.`);
    else setText($("state"), "No leader. The others are holding an election.");
    hero.classList.toggle("leaderless", !lead);
    $("kill").setAttribute("aria-disabled", String(!lead));
    $("restart").setAttribute("aria-disabled", String(up === NODES));
  }

  let playing = !still.matches;
  let visible = true;
  let last = 0;
  let carry = 0;

  function frame(time) {
    if (!playing || !visible || document.hidden) {
      last = 0;
      return;
    }
    const seconds = last ? Math.min((time - last) / 1000, 0.05) : 0.016;
    drops.tick(seconds, last ? time - last : 0);
    last = time;
    carry += seconds * 1000 * (leader() ? SPEED : 2 * SPEED); // do not keep visitors waiting
    const whole = Math.floor(carry);
    carry -= whole;
    if (whole > 0) sim.run_for(whole);
    read();
    words();
    drops.move(state, seconds);
    drops.draw(state, state.now + carry);
    requestAnimationFrame(frame);
  }

  /** Paused, or less motion wanted: show where things end up, in one step. */
  function showEnd() {
    settle();
    words();
    drops.move(state, null);
    drops.draw(state, state.now);
  }

  function resume() {
    if (playing && visible && !document.hidden && last === 0) requestAnimationFrame(frame);
  }

  function act(change) {
    change();
    read();
    words();
    if (!playing) showEnd();
  }

  function press(id, action) {
    $(id).addEventListener("click", () => {
      if ($(id).getAttribute("aria-disabled") !== "true") action();
    });
  }
  press("kill", () => act(() => sim.kill(state.leader)));
  press("restart", () => act(() => state.nodes.forEach((n) => sim.restart(n.id))));
  press("pause", () => {
    playing = !playing;
    setText($("pause"), playing ? "Pause" : "Play");
    resume();
  });
  setText($("pause"), playing ? "Pause" : "Play");

  hero.addEventListener("pointermove", (event) => {
    if (event.pointerType !== "touch") drops.aim((event.clientX / innerWidth) * 2 - 1, (event.clientY / innerHeight) * 2 - 1);
  });
  new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    resume();
  }).observe(canvas);
  document.addEventListener("visibilitychange", resume);
  new ResizeObserver(() => {
    drops.resize();
    drops.draw(state, state.now + carry);
  }).observe(canvas);
  canvas.addEventListener("webglcontextlost", () => {
    playing = false;
    hero.classList.remove("live");
  });

  words();
  drops.move(state, null);
  drops.resize();
  drops.draw(state, state.now);
  hero.classList.add("live");
  resume();
}

trackReading();
startCluster().catch((error) => {
  // The picture is an extra; the page says everything without it.
  console.warn("The 3D cluster could not start:", error);
  $("top").classList.add("flat");
});
