// The /sim page: drives the WebAssembly build of ferrokv's simulator
// (crates/sim-wasm) and draws its state. All behaviour is in the Rust code;
// this file only passes on requests and renders JSON. Text goes through
// textContent, never innerHTML.

import { createDrops } from "/home/drops.js";
import init, { Sim } from "/sim/pkg/ferrokv_sim_wasm.js";

const $ = (id) => document.getElementById(id);
const SVG = "http://www.w3.org/2000/svg";
const MAX_SEED = 2n ** 64n - 1n;
const DEFAULT_SEED = 7n;
const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");

// Keys are ViolationKind variants of ferrokv-sim.
const CHECKS = [
  [["ElectionSafety"], "Election safety", "at most one leader per term"],
  [["LogMatching"], "Log matching", "logs that share an entry agree on everything before it"],
  [["LeaderCompleteness"], "Leader completeness", "a new leader has every committed entry"],
  [["StateMachineSafety"], "State machine safety", "no two nodes apply different entries at one index"],
  [["LeaderAppendOnly"], "Leader append-only", "a leader never changes its own entries"],
  [["DoubleVote"], "One vote per term", "no node votes for two candidates in a term"],
  [["CommitRule"], "Commit rule", "a commit is on the disks of a majority"],
  [["DriverContract", "ClientContract"], "Honest answers", "no client is told something false"],
];

const SHAPES = {
  vote: "M0-6 6 0 0 6-6 0z",
  append: "M-5-5H5V5H-5z",
  heartbeat: "M-3.5 0a3.5 3.5 0 1 0 7 0a3.5 3.5 0 1 0-7 0z",
  snapshot: "M-6-6H6V6H-6z",
  other: "M0-5 5 4H-5z",
};

const HINT = $("feedback").textContent;

let sim = null;
let state = null;
let run = { seed: DEFAULT_SEED, nodes: 5, scenario: "calm" };
let playing = false;
let lastFrame = 0;
let carry = 0; // virtual ms not simulated yet, below 1
let lastText = 0;
let lastSummary = 0;
let lastLeader = null;
let sentAt = new Map(); // message key -> virtual time it was first seen
let cards = [];
let drops = null; // the 3D scene; null means the flat diagram is shown
let moveUntil = 0; // paused, the drops still come to rest until this time
let moving = false;
let lastMove = 0;

// ---- Small DOM helpers ------------------------------------------------------

function make(tag, className, text) {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (text !== undefined) element.textContent = text;
  return element;
}

function draw(tag, className, attributes) {
  const element = document.createElementNS(SVG, tag);
  element.setAttribute("class", className);
  for (const [name, value] of Object.entries(attributes ?? {})) element.setAttribute(name, value);
  return element;
}

/** Changes the text only if it differs, so selections and live regions rest. */
function setText(element, text) {
  if (element.textContent !== text) element.textContent = text;
}

/** Unlike `disabled`, this keeps the keyboard focus where it is. */
function setEnabled(button, enabled) {
  button.setAttribute("aria-disabled", String(!enabled));
}

function onPress(button, action) {
  button.addEventListener("click", () => {
    if (button.getAttribute("aria-disabled") !== "true") action();
  });
}

function list(ids) {
  return ids.length < 2 ? ids.join("") : `${ids.slice(0, -1).join(", ")} and ${ids.at(-1)}`;
}

// ---- The run ----------------------------------------------------------------

function parseSeed(text) {
  if (!/^\d{1,20}$/.test(text)) return null;
  const seed = BigInt(text);
  return seed <= MAX_SEED ? seed : null;
}

/** Reads ?seed=7&nodes=5&scenario=calm; anything odd falls back to defaults. */
function readUrl() {
  const query = new URLSearchParams(location.search);
  const wanted = query.get("seed");
  const seed = wanted === null ? DEFAULT_SEED : parseSeed(wanted.trim());
  if (seed === null) setText($("setup-message"), `"${wanted.slice(0, 30)}" is not a seed, so this is seed ${DEFAULT_SEED}.`);
  return {
    seed: seed ?? DEFAULT_SEED,
    nodes: query.get("nodes") === "3" ? 3 : 5,
    scenario: query.get("scenario") === "faults" ? "faults" : "calm",
  };
}

function link() {
  const url = new URL("/sim", location.origin);
  url.search = new URLSearchParams({ seed: run.seed, nodes: run.nodes, scenario: run.scenario });
  return url.href;
}

function start(wanted) {
  run = wanted;
  sim?.free();
  sim = null;
  sim = new Sim(run.seed, run.nodes, run.scenario);
  carry = 0;
  sentAt = new Map();
  $("seed").value = String(run.seed);
  $("nodes").value = String(run.nodes);
  $("scenario").value = run.scenario;
  history.replaceState(null, "", link());
  feedback(HINT);
  buildCluster();
  if (guard(() => { state = JSON.parse(sim.state()); })) drops?.build(state);
  refresh(true);
}

/** Runs `action` on the simulator. A panic in the core ends the run. */
function guard(action) {
  if (!sim) return false;
  try {
    action();
    return true;
  } catch (error) {
    if (error instanceof WebAssembly.RuntimeError) {
      sim = null; // its memory cannot be trusted any more
      setPlaying(false);
      fatal(`The simulator crashed on seed ${run.seed} (${error.message}). That is a bug. Reload the page to go on.`);
    } else {
      feedback(error.message);
    }
    return false;
  }
}

/** Lets the visitor change something, then shows the result. */
function intervene(action, message) {
  if (guard(action)) {
    feedback(playing ? message : `${message} Press Play to see what follows.`);
    refresh(true);
  }
}

function setPlaying(value) {
  playing = value;
  if (playing) animateDrops();
  setText($("play"), playing ? "Pause" : "Play");
  if (playing) {
    lastFrame = performance.now();
    requestAnimationFrame(frame);
  }
}

function frame(time) {
  if (!playing) return;
  // A tab in the background gets no frames; do not catch up on return.
  const elapsed = Math.min(Math.max(time - lastFrame, 0), 100);
  lastFrame = time;
  carry += (elapsed * Number($("speed").value)) / 1000;
  const whole = Math.floor(carry);
  carry -= whole;
  if (whole > 0 && !guard(() => sim.run_for(whole))) return;
  refresh(false);
  if (state.violation) {
    setPlaying(false);
    refresh(true); // the last frame may have skipped the text
    return;
  }
  requestAnimationFrame(frame);
}

function advance(action) {
  setPlaying(false);
  carry = 0;
  if (guard(action)) refresh(true);
}

/** Reads the state and draws it. Text follows a few times per second. */
function refresh(everything) {
  if (!guard(() => { state = JSON.parse(sim.state()); })) return;
  if (drops) drops.label(state);
  else drawDiagram();
  if (everything) animateDrops();
  const now = performance.now();
  if (everything || now - lastText > 120) {
    lastText = now;
    drawText();
  }
  // Screen readers get a calmer pace, except for a new leader.
  if (everything || state.leader !== lastLeader || now - lastSummary > 1500) {
    lastLeader = state.leader;
    lastSummary = now;
    setText($("summary"), summary());
  }
}

// ---- The 3D scene and the scroll ------------------------------------------------

/** How far the visitor has scrolled through the chapters, from 0 to 1. */
function progress() {
  const room = document.documentElement.scrollHeight - innerHeight;
  return room > 0 ? Math.min(Math.max(scrollY / room, 0), 1) : 0;
}

/** Starts the drawing loop, or draws once for visitors who want less motion. */
function animateDrops() {
  if (!drops || !state) return;
  if (reducedMotion.matches) {
    drops.move(state, null);
    drops.draw(state, state.now + carry);
    return;
  }
  moveUntil = performance.now() + 2500;
  if (!moving) {
    moving = true;
    lastMove = 0;
    requestAnimationFrame(moveDrops);
  }
}

function moveDrops(time) {
  if (!drops || document.hidden || (!playing && time > moveUntil)) {
    moving = false;
    return;
  }
  const seconds = lastMove ? Math.min((time - lastMove) / 1000, 0.05) : 0.016;
  drops.tick(playing ? seconds : 0, lastMove ? time - lastMove : 0);
  lastMove = time;
  drops.move(state, seconds, progress() * 2.4 * Math.PI); // the cluster turns as you scroll
  drops.draw(state, state.now + carry);
  requestAnimationFrame(moveDrops);
}

function startDrops() {
  const pinned = $("pinned");
  const canvas = $("stage");
  try {
    drops = createDrops({
      canvas,
      orbs: $("orbs"),
      cuts: $("cuts"),
      lens: (width, height) => ({ distance: 11.8 * Math.max(1, 0.86 / (width / height)), shift: [0, width / height > 1.1 ? 0 : 0.06] }),
      onPress: (id) => (isUp(state.nodes[id - 1]) ? kill(id) : restart(id)),
    });
  } catch (error) {
    console.warn("No 3D here, so the flat diagram is shown:", error);
    return;
  }
  pinned.classList.add("live");
  pinned.addEventListener("pointermove", (event) => {
    if (event.pointerType === "touch") return;
    const box = pinned.getBoundingClientRect();
    drops?.aim(((event.clientX - box.left) / box.width) * 2 - 1, ((event.clientY - box.top) / box.height) * 2 - 1);
    animateDrops();
  });
  addEventListener("scroll", animateDrops, { passive: true });
  document.addEventListener("visibilitychange", animateDrops);
  new ResizeObserver(() => {
    drops?.resize();
    animateDrops();
  }).observe(canvas);
  canvas.addEventListener("webglcontextlost", () => {
    drops = null;
    pinned.classList.remove("live");
    if (state) drawDiagram();
  });
}

/** Parts of a chapter swing into place as they come into view. */
function revealOnScroll() {
  if (reducedMotion.matches) return;
  const parts = document.querySelectorAll(".chapter > *");
  const watch = new IntersectionObserver((entries) => {
    for (const { target, isIntersecting, boundingClientRect } of entries) {
      if (isIntersecting) target.classList.add("in");
      // Below the screen again: ready to swing in once more.
      else if (boundingClientRect.top > innerHeight * 0.8) target.classList.remove("in");
    }
  }, { rootMargin: "0px 0px -14% 0px" });
  for (const part of parts) {
    part.classList.add("part");
    part.addEventListener("focusin", () => part.classList.add("in"));
    watch.observe(part);
  }
}

// ---- What the state means -----------------------------------------------------

const isUp = (node) => node.role !== "down";
const isCut = (a, b) => state.cuts.some(([from, to]) => from === a && to === b);
const leader = () => state.nodes.find((node) => node.id === state.leader);

/** Nodes that `id` can talk to in both directions, itself included. */
function reach(id) {
  return state.nodes.filter((n) => n.id === id || (isUp(n) && !isCut(id, n.id) && !isCut(n.id, id))).length;
}

function summary() {
  const majority = Math.floor(state.nodes.length / 2) + 1;
  const down = state.nodes.filter((n) => !isUp(n)).map((n) => n.id);
  const parts = [];
  if (state.violation) parts.push("A safety check failed and the run stopped.");
  const lead = leader();
  if (lead && reach(lead.id) < majority) {
    parts.push(`Node ${lead.id} still believes it leads term ${lead.term}, but it cannot reach a majority, so it cannot commit new writes.`);
  } else if (lead) {
    parts.push(`Node ${lead.id} leads term ${lead.term}.`);
  } else if (state.nodes.length - down.length < majority) {
    parts.push(`No leader: a majority of ${majority} nodes is needed and only ${state.nodes.length - down.length} are up.`);
  } else {
    parts.push("No leader right now.");
  }
  if (down.length > 0) parts.push(`Node${down.length > 1 ? "s" : ""} ${list(down)} ${down.length > 1 ? "are" : "is"} down.`);
  const pairs = new Set(state.cuts.map(([a, b]) => `${Math.min(a, b)}-${Math.max(a, b)}`));
  if (pairs.size > 0) parts.push(`${pairs.size} link${pairs.size > 1 ? "s" : ""} cut: ${list([...pairs])}.`);
  return parts.join(" ");
}

// ---- Drawing --------------------------------------------------------------------

let places = [];
let linkLines = new Map();
let circles = [];

/** Builds everything that depends on the cluster size, once per run. */
function buildCluster() {
  const n = run.nodes;
  const ids = Array.from({ length: n }, (_, i) => i + 1);
  places = ids.map((_, i) => {
    const angle = (i / n) * 2 * Math.PI - Math.PI / 2;
    return { x: 200 + 128 * Math.cos(angle), y: (n === 3 ? 180 : 162) + 112 * Math.sin(angle) };
  });

  linkLines = new Map();
  for (const from of ids) {
    for (const to of ids) {
      if (from === to) continue;
      const [a, b] = lane(from, to);
      linkLines.set(`${from}>${to}`, draw("line", "link", { x1: a.x, y1: a.y, x2: b.x, y2: b.y }));
    }
  }
  $("links").replaceChildren(...linkLines.values());
  $("messages").replaceChildren();

  circles = ids.map((id, i) => {
    const group = draw("g", "node", { transform: `translate(${places[i].x} ${places[i].y})` });
    const name = draw("text", "node-name", { y: -9 });
    name.textContent = `Node ${id}`;
    const role = draw("text", "node-role", { y: 6 });
    const term = draw("text", "node-role", { y: 20 });
    group.append(draw("circle", "node-disc", { r: 36 }), name, role, term);
    return { group, role, term };
  });
  $("circles").replaceChildren(...circles.map((c) => c.group));

  cards = ids.map(makeCard);
  $("cards").replaceChildren(...cards.map((c) => c.root));
  for (const [select, chosen] of [[$("cut-a"), 1], [$("cut-b"), 2]]) {
    select.replaceChildren(...ids.map((id) => make("option", "", String(id))));
    select.value = String(chosen);
  }
}

/** Each direction of a link has its own lane, a little to one side. */
function lane(from, to) {
  const a = places[from - 1];
  const b = places[to - 1];
  const length = Math.hypot(b.x - a.x, b.y - a.y);
  const side = { x: (-(b.y - a.y) / length) * 5, y: ((b.x - a.x) / length) * 5 };
  return [{ x: a.x + side.x, y: a.y + side.y }, { x: b.x + side.x, y: b.y + side.y }];
}

function drawDiagram() {
  const cut = new Set(state.cuts.map(([a, b]) => `${a}>${b}`));
  for (const [key, line] of linkLines) line.classList.toggle("link-cut", cut.has(key));

  state.nodes.forEach((node, i) => {
    circles[i].group.setAttribute("class", `node node-${node.role}`);
    setText(circles[i].role, node.role === "pre-candidate" ? "pre-vote" : node.role);
    setText(circles[i].term, `term ${node.term}`);
  });

  const now = state.now + carry;
  const still = reducedMotion.matches;
  const layer = $("messages");
  const known = new Map();
  const copies = new Map();
  state.messages.forEach((message, i) => {
    let key = `${message.at} ${message.text}`;
    const copy = copies.get(key) ?? 0;
    copies.set(key, copy + 1);
    if (copy > 0) key += ` #${copy}`;
    const sent = sentAt.get(key) ?? state.now;
    known.set(key, sent);
    const [a, b] = lane(message.from, message.to);
    // Without motion, messages stand still on their link.
    const way = still ? 0.62 : Math.min(Math.max((now - sent) / Math.max(message.at - sent, 1), 0), 1);
    const shape = layer.children[i] ?? layer.appendChild(draw("path", "msg"));
    shape.setAttribute("class", `msg msg-${message.class}${message.reply ? " msg-reply" : ""}`);
    shape.setAttribute("d", SHAPES[message.class] ?? SHAPES.other);
    shape.setAttribute("transform", `translate(${a.x + (b.x - a.x) * way} ${a.y + (b.y - a.y) * way})`);
  });
  while (layer.children.length > state.messages.length) layer.lastChild.remove();
  sentAt = known;
}

function makeCard(id) {
  const root = make("li", "node-card");
  const head = make("div", "node-head");
  const role = make("span", "tag");
  head.append(make("h3", "", `Node ${id}`), role);
  const facts = make("p", "small");
  const log = make("div", "log");
  log.setAttribute("aria-hidden", "true"); // `facts` says the same in words
  const buttons = make("div", "controls");
  const power = make("button", "", "Kill");
  const cutOff = make("button", "", "Cut off");
  const write = make("button", "", "Write");
  for (const button of [power, cutOff, write]) button.type = "button";
  cutOff.setAttribute("aria-label", `Cut off node ${id}`);
  write.setAttribute("aria-label", `Write to node ${id}`);
  onPress(power, () => (isUp(state.nodes[id - 1]) ? kill(id) : restart(id)));
  onPress(cutOff, () => isolate(id));
  onPress(write, () => propose(id));
  buttons.append(power, cutOff, write);
  root.append(head, facts, log, buttons);
  return { root, role, facts, log, power, cutOff, write };
}

function drawCard(card, node) {
  const up = isUp(node);
  setText(card.role, node.role);
  card.role.className = `tag${node.role === "leader" ? " tag-part" : node.role === "down" ? " tag-bad" : ""}`;
  setText(card.facts, up
    ? `Term ${node.term} · last entry ${node.last} · committed up to ${node.commit}`
    : `On its disk: term ${node.term}, last entry ${node.last}`);
  setText(card.power, up ? "Kill" : "Restart");
  card.power.setAttribute("aria-label", `${up ? "Kill" : "Restart"} node ${node.id}`);
  setEnabled(card.write, up && !state.violation);
  setEnabled(card.cutOff, state.nodes.some((n) => n.id !== node.id && !(isCut(node.id, n.id) && isCut(n.id, node.id))));

  node.log.forEach((entry, i) => {
    const box = card.log.children[i] ?? card.log.appendChild(makeEntry());
    box.className = `entry${node.commit !== null && entry.index <= node.commit ? " entry-committed" : ""}`;
    setText(box.children[0], String(entry.index));
    setText(box.children[1], `t${entry.term}`);
  });
  while (card.log.children.length > node.log.length) card.log.lastChild.remove();
}

function makeEntry() {
  const box = make("span", "entry");
  box.append(make("b", ""), make("span", ""));
  return box;
}

function drawText() {
  setText($("clock"), `${state.now} ms of virtual time · ${state.events} events ·`);
  setText($("in-flight"), `messages in flight: ${state.messages.length}`);

  const broken = state.violation;
  $("verdict").classList.toggle("verdict-bad", Boolean(broken));
  // `role=status` would read out every change, so the text has no counters.
  setText($("verdict"), broken ? `Broken: ${broken.detail}` : "Nothing broken so far");
  CHECKS.forEach(([kinds], i) => {
    const bad = Boolean(broken) && kinds.includes(broken.kind);
    const row = $("checks").children[i];
    row.classList.toggle("check-bad", bad);
    setText(row.firstChild, bad ? "Broken" : "Holds");
  });

  state.nodes.forEach((node, i) => drawCard(cards[i], node));

  const live = !broken;
  const lead = Boolean(leader());
  setEnabled($("kill-leader"), live && lead);
  setEnabled($("cut-leader"), live && lead);
  setEnabled($("write-leader"), live && lead);
  setEnabled($("heal"), live && state.cuts.length > 0);
  setEnabled($("restart-all"), live && state.nodes.some((n) => !isUp(n)));

  $("no-writes").hidden = state.writes.length > 0;
  fillLines($("writes"), state.writes.slice(-10).reverse().map((w) => [`#${w.value}`, `to node ${w.node}: ${outcome(w)}`]));
  fillLines($("events"), state.log.slice(-10).reverse().map((e) => [`${e.at} ms`, e.text]));
  drawReplay();
}

function outcome(write) {
  if (write.committed !== null) return `committed at index ${write.committed}`;
  switch (write.outcome) {
    case "failed": return "refused or discarded, it had no effect";
    case "unknown": return "node crashed first, so the outcome is unknown";
    default: return "waiting for a majority";
  }
}

function fillLines(target, lines) {
  lines.forEach(([label, text], i) => {
    let row = target.children[i];
    if (!row) {
      row = target.appendChild(make("li", ""));
      row.append(make("span", "line-label"), make("span", ""));
    }
    setText(row.children[0], label);
    setText(row.children[1], text);
  });
  while (target.children.length > lines.length) target.lastChild.remove();
}

function command() {
  return `FERROKV_SIM_SEED=${run.seed} cargo run -p ferrokv-sim-wasm --example replay -- --nodes ${run.nodes} --scenario ${run.scenario} --events ${state.events}`;
}

function drawReplay() {
  const exact = !state.intervened && !playing;
  $("replay-native").hidden = !exact;
  setEnabled($("copy-command"), exact);
  if (state.intervened) {
    setText($("replay-text"), "You changed this run, so the seed alone no longer reproduces it. Start the seed again for a run that replays.");
  } else if (playing) {
    setText($("replay-text"), "You have not touched this run, so its seed reproduces it exactly, here and natively. Pause to get the command for this moment.");
  } else {
    setText($("replay-text"), "You have not touched this run, so its seed reproduces it exactly. In a checkout of the repository, this runs the native build to the same event:");
    setText($("replay-command"), command());
    setText($("replay-hash"), `trace_hash=${state.hash}`);
  }
}

// ---- Requests from the visitor ------------------------------------------------------

function feedback(text) {
  setText($("feedback"), text);
}

function showApp(shown) {
  for (const part of document.querySelectorAll("[data-app]")) part.hidden = !shown;
}

function fatal(text) {
  $("error").hidden = false;
  setText($("error"), text);
}

function kill(id) {
  intervene(() => sim.kill(id), `Killed node ${id}. What it had not written to disk is lost.`);
}

function restart(id) {
  intervene(() => sim.restart(id), `Restarted node ${id} from its disk.`);
}

function isolate(id) {
  intervene(() => {
    for (const other of state.nodes) if (other.id !== id) sim.partition(id, other.id);
  }, `Cut off node ${id} from every other node.`);
}

function propose(id) {
  const role = state.nodes[id - 1].role;
  intervene(
    () => sim.propose(id, 0),
    role === "leader" ? `Sent a write to node ${id}.` : `Sent a write to node ${id}. It is not the leader, so it refuses.`,
  );
}

async function copy(text, what) {
  try {
    await navigator.clipboard.writeText(text);
    setText($("copied"), `${what} copied.`);
  } catch {
    setText($("copied"), "Your browser did not allow copying.");
  }
}

function connect() {
  $("setup").addEventListener("submit", (event) => {
    event.preventDefault();
    const seed = parseSeed($("seed").value.trim());
    $("seed").setAttribute("aria-invalid", String(seed === null));
    if (seed === null) {
      $("seed").focus();
      setText($("setup-message"), `A seed is a whole number from 0 to ${MAX_SEED}.`);
      return;
    }
    if (guard(() => start({ seed, nodes: Number($("nodes").value), scenario: $("scenario").value }))) {
      setText($("setup-message"), `Started seed ${seed}.`);
    }
  });
  $("random").addEventListener("click", () => {
    $("seed").value = String(crypto.getRandomValues(new Uint32Array(1))[0] % 1_000_000);
    $("setup").requestSubmit();
  });
  $("play").addEventListener("click", () => {
    if (state.violation) return;
    setPlaying(!playing);
    refresh(true);
  });
  $("step").addEventListener("click", () => advance(() => sim.step(1)));
  $("skip").addEventListener("click", () => advance(() => sim.run_for(10)));

  onPress($("kill-leader"), () => kill(state.leader));
  onPress($("cut-leader"), () => isolate(state.leader));
  onPress($("write-leader"), () => propose(state.leader));
  onPress($("heal"), () => intervene(() => sim.heal(), "Every link works again."));
  onPress($("restart-all"), () => intervene(() => {
    for (const node of state.nodes) sim.restart(node.id);
  }, "Restarted every node that was down."));
  $("cut-link").addEventListener("submit", (event) => {
    event.preventDefault();
    const [a, b] = [Number($("cut-a").value), Number($("cut-b").value)];
    if (a === b) feedback("Choose two different nodes.");
    else intervene(() => sim.partition(a, b), `Cut the link between nodes ${a} and ${b}.`);
  });

  onPress($("copy-link"), () => copy(link(), "Link"));
  onPress($("copy-command"), () => copy(command(), "Command"));
}

$("checks").append(...CHECKS.map(([, name, rule]) => {
  const row = make("li", "");
  const text = make("span", "");
  text.append(make("strong", "", name), `: ${rule}`);
  row.append(make("span", "check-state", "Holds"), text);
  return row;
}));

try {
  await init();
  connect();
  showApp(true);
  startDrops();
  revealOnScroll();
  start(readUrl());
  // Moving pictures only for visitors who did not ask for less motion.
  if (!reducedMotion.matches) setPlaying(true);
  refresh(true);
} catch (error) {
  showApp(false);
  fatal(`The simulator could not start: ${error.message}`);
}
