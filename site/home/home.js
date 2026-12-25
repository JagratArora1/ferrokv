// The home page: the opening screen is ferrokv's real Raft core, compiled to
// WebAssembly and shown as five drops of ferrofluid. This file runs the
// simulator, moves the drops to match its state, and keeps the log at the side
// of the page. Without JavaScript or WebGL2 the page is complete without it.

import { createScene } from "/home/scene.js";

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
  const phone = matchMedia("(max-width: 700px)").matches;
  const scene = createScene(canvas, phone ? 5 : 6);

  const sim = new Sim(BigInt(crypto.getRandomValues(new Uint32Array(1))[0]), NODES, "calm");
  let state;
  const read = () => { state = JSON.parse(sim.state()); };
  const leader = () => state.nodes.find((n) => n.id === state.leader && n.role === "leader");
  const settle = () => {
    for (let i = 0; i < 400; i++) {
      sim.run_for(10);
      read();
      if (leader()) break;
    }
  };
  settle(); // visitors arrive at a working cluster

  const drops = state.nodes.map((node, i) => ({ id: node.id, seed: i * 1.7, x: 0, y: 0, z: 0, r: 0.5, spikes: 0, collapse: 0, white: 0, fall: 0 }));
  const buttons = drops.map((drop) => {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "orb";
    const name = document.createElement("b");
    name.textContent = `Node ${drop.id}`;
    const role = document.createElement("span");
    button.append(name, " ", role);
    button.addEventListener("click", () => {
      const down = state.nodes[drop.id - 1].role === "down";
      act(() => (down ? sim.restart(drop.id) : sim.kill(drop.id)));
    });
    $("orbs").append(button);
    return { button, role };
  });

  // ---- Words ----

  let said = "";
  function words() {
    const lead = leader();
    const up = state.nodes.filter((n) => n.role !== "down").length;
    state.nodes.forEach((node, i) => {
      const down = node.role === "down";
      setText(buttons[i].role, down ? "restart" : node.role === "leader" ? "leader" : node.role.endsWith("candidate") ? "asking for votes" : "follower");
      buttons[i].button.classList.toggle("down", down);
      buttons[i].button.classList.toggle("lead", node === lead);
      buttons[i].button.title = down ? `Restart node ${node.id}` : `Kill node ${node.id}`;
    });
    let text;
    if (lead) text = `Node ${lead.id} leads term ${lead.term}. ${up} of ${NODES} nodes are up.`;
    else if (up < MAJORITY) text = `Only ${up} of ${NODES} nodes are up. Without a majority nobody can lead, and no write is accepted.`;
    else text = "No leader. The others are holding an election.";
    if (text !== said) setText($("state"), (said = text));
    hero.classList.toggle("leaderless", !lead);
    $("kill").setAttribute("aria-disabled", String(!lead));
    $("restart").setAttribute("aria-disabled", String(up === NODES));
  }

  // ---- Motion ----

  let playing = !still.matches;
  let visible = true;
  let last = 0;
  let clock = 0; // seconds of animation
  let carry = 0;
  let slow = 0;
  let quality = Math.min(devicePixelRatio || 1, 2);
  let sentAt = new Map();
  const pointer = { x: 0, y: 0, tx: 0, ty: 0 };

  function resize() {
    const { width, height } = canvas.getBoundingClientRect();
    canvas.width = Math.max(1, Math.round(width * quality));
    canvas.height = Math.max(1, Math.round(height * quality));
  }

  /** Moves the drops towards what the state says; `seconds` null means at once. */
  function move(seconds) {
    const ease = (rate) => (seconds === null ? 1 : 1 - Math.exp(-rate * seconds));
    const lead = leader();
    drops.forEach((drop, i) => {
      const node = state.nodes[i];
      const angle = (i / NODES) * 2 * Math.PI + Math.PI / 2 + 0.12 * Math.sin(clock * 0.25);
      const down = node.role === "down";
      const leads = node === lead;
      const asks = node.role.endsWith("candidate");
      drop.x = 2.05 * Math.cos(angle);
      drop.z = 1.75 * Math.sin(angle);
      const height = down ? 0.035 : (leads ? 1.25 : 0.85) + 0.05 * Math.sin(clock * 1.1 + drop.seed * 2);
      drop.r += ((leads ? 0.6 : 0.46) - drop.r) * ease(5);
      drop.spikes += ((leads ? 0.62 : asks ? 0.3 : 0.006) - drop.spikes) * ease(leads ? 3 : 6);
      if (down && seconds !== null) {
        drop.fall += 14 * seconds;
        drop.y = Math.max(drop.y - drop.fall * seconds, height);
        if (drop.y < 0.5) drop.collapse += (1 - drop.collapse) * ease(9);
      } else {
        drop.fall = 0;
        drop.y += (height - drop.y) * ease(3.5);
        drop.collapse += ((down ? 1 : 0) - drop.collapse) * ease(5);
      }
    });
  }

  /** Messages in flight, as small drops on an arc from sender to receiver. */
  function flying() {
    const now = state.now + carry;
    const known = new Map();
    const out = [];
    for (const message of state.messages) {
      const key = `${message.at} ${message.text}`;
      const sent = sentAt.get(key) ?? state.now;
      known.set(key, sent);
      const way = Math.min(Math.max((now - sent) / Math.max(message.at - sent, 1), 0), 1);
      const [a, b] = [drops[message.from - 1], drops[message.to - 1]];
      if (!a || !b || out.length >= 60) continue;
      const vote = message.class === "vote";
      const size = Math.sin(Math.PI * Math.min(Math.max(way, 0.04), 0.96));
      out.push({
        x: a.x + (b.x - a.x) * way,
        y: a.y + (b.y - a.y) * way + 0.55 * Math.sin(Math.PI * way) * (message.reply ? 0.5 : 1),
        z: a.z + (b.z - a.z) * way,
        r: (vote ? 0.1 : message.reply ? 0.045 : 0.075) * Math.sqrt(size),
        white: vote ? 1 : 0,
      });
    }
    sentAt = known;
    return out;
  }

  function draw() {
    const { width, height } = canvas.getBoundingClientRect();
    const wide = width > 900 && width > height;
    const distance = wide ? 11.6 * Math.max(1, 1.5 / (width / height)) : 11.5 * Math.max(1, 0.75 / (width / height));
    const swing = pointer.x * 0.28;
    const eye = [distance * Math.sin(swing), distance * (0.4 + pointer.y * 0.06), distance * Math.cos(swing)];
    scene.draw({
      nodes: drops, drops: flying(), eye, target: [0, 0.7, 0], fov: 0.56,
      shift: wide ? [0.42, -0.24] : [0, -0.14],
      magnet: [pointer.x * 4, 2.2 - pointer.y * 3, 3], time: clock,
    });
    drops.forEach((drop, i) => {
      // Above the drops at the back, below those in front, in front of a puddle.
      const tip = drop.r * (1.15 + drop.spikes * 0.7);
      const above = drop.z < -0.5 && drop.collapse < 0.5;
      const [x, y] = above
        ? scene.project(drop.x, drop.y + tip, drop.z)
        : scene.project(drop.x, (drop.y - tip) * (1 - drop.collapse), drop.z + drop.r * 1.9 * drop.collapse);
      buttons[i].button.style.transform = `translate(${(x * width).toFixed(1)}px, ${(y * height).toFixed(1)}px) translate(-50%, ${above ? -100 : 0}%)`;
    });
  }

  function frame(time) {
    if (!playing || !visible || document.hidden) {
      last = 0;
      return;
    }
    const seconds = last ? Math.min((time - last) / 1000, 0.05) : 0.016;
    // A slow graphics chip gets fewer pixels rather than fewer frames.
    slow = last && time - last > 30 ? slow + 1 : Math.max(slow - 1, 0);
    if (slow > 24 && quality > 0.75) {
      quality *= 0.8;
      slow = 0;
      resize();
    }
    last = time;
    clock += seconds;
    pointer.x += (pointer.tx - pointer.x) * 0.06;
    pointer.y += (pointer.ty - pointer.y) * 0.06;
    carry += seconds * 1000 * (leader() ? SPEED : 2 * SPEED); // do not keep visitors waiting
    const whole = Math.floor(carry);
    carry -= whole;
    if (whole > 0) sim.run_for(whole);
    read();
    words();
    move(seconds);
    draw();
    requestAnimationFrame(frame);
  }

  /** Paused, or less motion wanted: show where things end up, in one step. */
  function showEnd() {
    settle();
    words();
    move(null);
    draw();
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

  // The visitor's pointer is the magnet.
  hero.addEventListener("pointermove", (event) => {
    if (event.pointerType === "touch") return;
    pointer.tx = (event.clientX / innerWidth) * 2 - 1;
    pointer.ty = (event.clientY / innerHeight) * 2 - 1;
  });
  new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    resume();
  }).observe(canvas);
  document.addEventListener("visibilitychange", resume);
  new ResizeObserver(() => {
    resize();
    draw();
  }).observe(canvas);
  canvas.addEventListener("webglcontextlost", () => {
    playing = false;
    hero.classList.remove("live");
  });

  words();
  move(null);
  resize();
  draw();
  hero.classList.add("live");
  resume();
}

trackReading();
startCluster().catch((error) => {
  // The picture is an extra; the page says everything without it.
  console.warn("The 3D cluster could not start:", error);
  $("top").classList.add("flat");
});
