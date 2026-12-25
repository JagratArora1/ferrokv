// Turns a simulator state into the ferrofluid scene: one drop and one button
// per node, small drops for messages, lines for cut links. Used by the home
// page and by /sim.

import { createScene } from "/home/scene.js";

const SVG = "http://www.w3.org/2000/svg";

function setText(element, text) {
  if (element.textContent !== text) element.textContent = text;
}

/** The leader of a state, if it is up. */
export function leaderOf(state) {
  return state.nodes.find((n) => n.id === state.leader && n.role === "leader");
}

/**
 * `canvas` is drawn on, `orbs` gets the buttons, `cuts` (an <svg>, optional)
 * the cut links. `lens(width, height)` gives the camera's {distance, shift}.
 * Throws if the browser has no WebGL2.
 */
export function createDrops({ canvas, orbs, cuts, lens, onPress }) {
  const scene = createScene(canvas, matchMedia("(max-width: 700px)").matches ? 5 : 6);
  const pointer = { x: 0, y: 0, tx: 0, ty: 0 };
  let drops = [];
  let buttons = [];
  let sentAt = new Map();
  let clock = 0;
  let turn = 0;
  let quality = Math.min(devicePixelRatio || 1, 2);
  let slow = 0;

  function build(state) {
    sentAt = new Map();
    drops = state.nodes.map((node, i) => ({ id: node.id, seed: i * 1.7, x: 0, y: 0, z: 0, r: 0.5, spikes: 0, collapse: 0, white: 0, fall: 0 }));
    buttons = drops.map((drop) => {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "orb";
      const name = document.createElement("b");
      name.textContent = `Node ${drop.id}`;
      const role = document.createElement("span");
      button.append(name, " ", role);
      button.addEventListener("click", () => onPress(drop.id));
      return { button, role };
    });
    orbs.replaceChildren(...buttons.map((b) => b.button));
  }

  function label(state) {
    state.nodes.forEach((node, i) => {
      const down = node.role === "down";
      setText(buttons[i].role, down ? "restart" : node.role.endsWith("candidate") ? "asking for votes" : node.role);
      buttons[i].button.classList.toggle("down", down);
      buttons[i].button.title = down ? `Restart node ${node.id}` : `Kill node ${node.id}`;
    });
  }

  /** Moves the drops towards what the state says; `seconds` null means at once. */
  function move(state, seconds, wantedTurn = 0) {
    const ease = (rate) => (seconds === null ? 1 : 1 - Math.exp(-rate * seconds));
    const lead = leaderOf(state);
    turn += (wantedTurn - turn) * ease(4);
    pointer.x += (pointer.tx - pointer.x) * ease(4);
    pointer.y += (pointer.ty - pointer.y) * ease(4);
    drops.forEach((drop, i) => {
      const node = state.nodes[i];
      const angle = (i / drops.length) * 2 * Math.PI + Math.PI / 2 + turn + 0.12 * Math.sin(clock * 0.25);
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
  function flying(state, now) {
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

  function drawCuts(state, width, height) {
    const pairs = [...new Set(state.cuts.map(([a, b]) => `${Math.min(a, b)} ${Math.max(a, b)}`))];
    pairs.forEach((pair, i) => {
      const line = cuts.children[i] ?? cuts.appendChild(document.createElementNS(SVG, "line"));
      const [from, to] = pair.split(" ").map((id) => drops[id - 1]);
      const [x1, y1] = scene.project(from.x, from.y, from.z);
      const [x2, y2] = scene.project(to.x, to.y, to.z);
      for (const [name, value] of Object.entries({ x1: x1 * width, y1: y1 * height, x2: x2 * width, y2: y2 * height })) {
        line.setAttribute(name, value.toFixed(1));
      }
    });
    while (cuts.children.length > pairs.length) cuts.lastChild.remove();
  }

  function draw(state, now) {
    const { width, height } = canvas.getBoundingClientRect();
    if (width === 0 || height === 0) return;
    const { distance, shift } = lens(width, height);
    const swing = pointer.x * 0.28;
    const eye = [distance * Math.sin(swing), distance * (0.4 + pointer.y * 0.06), distance * Math.cos(swing)];
    scene.draw({
      nodes: drops, drops: flying(state, now), eye, target: [0, 0.7, 0], fov: 0.56, shift,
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
    if (cuts) drawCuts(state, width, height);
  }

  function resize() {
    const { width, height } = canvas.getBoundingClientRect();
    canvas.width = Math.max(1, Math.round(width * quality));
    canvas.height = Math.max(1, Math.round(height * quality));
  }

  return {
    build, label, move, draw, resize,
    /** Advances the animation. A slow graphics chip gets fewer pixels. */
    tick(seconds, milliseconds) {
      clock += seconds;
      slow = milliseconds > 30 ? slow + 1 : Math.max(slow - 1, 0);
      if (slow > 24 && quality > 0.75) {
        quality *= 0.8;
        slow = 0;
        resize();
      }
    },
    /** The visitor's pointer is the magnet: -1 to 1 in both directions. */
    aim(x, y) {
      pointer.tx = x;
      pointer.ty = y;
    },
  };
}
