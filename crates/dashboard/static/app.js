"use strict";

// Every mutating request carries this header; the server refuses requests
// without it (a CSRF guard, see docs/ARCHITECTURE.md).
const CONTROL = { "x-ferrokv-dashboard": "1", "content-type": "application/json" };
const MAX_EVENTS = 50;

const byId = (id) => document.getElementById(id);
const rows = new Map();
let previous = null;
let leaderId = null;

function setStatus(text, bad) {
  byId("status").textContent = text;
  byId("status").className = bad ? "bad" : "";
}

function log(text) {
  const item = document.createElement("li");
  item.textContent = new Date().toLocaleTimeString() + "  " + text;
  byId("log").prepend(item);
  while (byId("log").childElementCount > MAX_EVENTS) byId("log").lastElementChild.remove();
}

async function control(what, path, body) {
  try {
    const init = { method: "POST", headers: CONTROL };
    if (body !== undefined) init.body = JSON.stringify(body);
    const reply = await fetch(path, init);
    log(reply.ok ? what : what + " failed: " + (await reply.text()).trim());
  } catch {
    log(what + " failed: no connection to the dashboard");
  }
}

function button(label, onClick) {
  const element = document.createElement("button");
  element.type = "button";
  element.textContent = label;
  element.addEventListener("click", onClick);
  return element;
}

const kill = (id) => control("kill n" + id, "/nodes/" + id + "/kill");
const restart = (id) => control("restart n" + id, "/nodes/" + id + "/restart");
const isolate = (id) => control("isolate n" + id, "/partition", { isolate: id });

// Rows are created once and then updated in place: replacing them on every
// snapshot would swallow clicks that are in progress.
function rowFor(id) {
  if (rows.has(id)) return rows.get(id);
  const tr = document.createElement("tr");
  const cells = {};
  for (const name of ["id", "role", "term", "leader", "commit", "applied", "log", "addr"]) {
    cells[name] = document.createElement("td");
    cells[name].className = name;
    tr.append(cells[name]);
  }
  cells.id.textContent = "n" + id;
  const actions = document.createElement("td");
  const row = {
    tr,
    cells,
    kill: button("Kill", () => kill(id)),
    restart: button("Restart", () => restart(id)),
    isolate: button("Isolate", () => isolate(id)),
  };
  actions.append(row.kill, row.restart, row.isolate);
  tr.append(actions);
  byId("nodes").append(tr);
  rows.set(id, row);
  return row;
}

const show = (value) => (value === null ? "–" : String(value));

function state(node) {
  if (node.crashed) return "crashed";
  if (!node.up) return "down";
  return node.role === null ? "no answer" : node.role;
}

// A deposed leader may still claim the role; the highest term wins.
function currentLeader(nodes) {
  const claims = nodes.filter((node) => node.role === "leader");
  return claims.reduce((best, node) => (!best || node.term > best.term ? node : best), null);
}

function render(snapshot) {
  const leader = currentLeader(snapshot.nodes);
  leaderId = leader ? leader.id : null;
  for (const node of snapshot.nodes) {
    const row = rowFor(node.id);
    const { cells } = row;
    cells.role.textContent = state(node);
    cells.term.textContent = show(node.term);
    cells.leader.textContent = node.leader === null ? "–" : "n" + node.leader;
    cells.commit.textContent = show(node.commit_index);
    cells.applied.textContent = show(node.applied_index);
    cells.log.textContent = show(node.log_len);
    cells.addr.textContent = node.client_addr;
    row.tr.className = !node.up ? "down" : node.role === null ? "silent" : node.role;
    row.kill.disabled = !node.up;
    row.restart.disabled = node.up;
  }
  const up = snapshot.nodes.filter((node) => node.up).length;
  byId("summary").textContent =
    up + " of " + snapshot.nodes.length + " nodes up, " +
    (leader ? "n" + leader.id + " leads term " + leader.term : "no leader");
  byId("cuts").textContent = snapshot.cuts.length
    ? "Cut links: " + snapshot.cuts.map(([from, to]) => "n" + from + " → n" + to).join(", ")
    : "";
  byId("kill-leader").disabled = leader === null;
  byId("isolate-leader").disabled = leader === null;
  byId("heal").disabled = snapshot.cuts.length === 0;
  logChanges(snapshot);
  previous = snapshot;
}

function logChanges(snapshot) {
  for (const node of snapshot.nodes) {
    const before = previous && previous.nodes.find((other) => other.id === node.id);
    if (!before || state(before) === state(node)) continue;
    const term = node.term === null ? "" : " (term " + node.term + ")";
    log("n" + node.id + ": " + state(before) + " → " + state(node) + term);
  }
}

byId("kill-leader").addEventListener("click", () => leaderId !== null && kill(leaderId));
byId("isolate-leader").addEventListener("click", () => leaderId !== null && isolate(leaderId));
byId("heal").addEventListener("click", () => control("heal all links", "/heal"));

const events = new EventSource("/events");
events.onmessage = (event) => {
  setStatus("Live", false);
  render(JSON.parse(event.data));
};
events.onerror = () => setStatus("Disconnected, retrying", true);
