// The ferrofluid on the home page: plain WebGL2, no library. Every node is one
// drop of black liquid. All shapes come from one sphere mesh; the vertex shader
// raises the spikes and flattens a dead node into a puddle.

const SPIKES = 96;
const REACH = 0.21; // angle from a spike's tip to its foot, in radians
const RED = [1, 0.263, 0.133]; // --red in styles.css
const MAX_BODIES = 16; // drops with a shadow

const BODY_VERTEX = `#version 300 es
precision highp float;
layout(location=0) in vec3 n;       // direction from the centre
layout(location=1) in vec4 spike;   // nearest spike axis, and its phase
layout(location=2) in vec4 place;   // centre, radius
layout(location=3) in vec4 shape;   // spike length, collapse, seed, whiteness
uniform mat4 camera;
uniform vec3 magnet;
uniform float time, flip;
out vec3 world, normal;
out float white;
void main() {
  float d = clamp(dot(n, spike.xyz), -1.0, 1.0);
  float angle = acos(d);
  float s = max(1.0 - angle / ${REACH.toFixed(3)}, 0.0);
  float pull = 0.72 + 0.5 * max(dot(spike.xyz, normalize(magnet - place.xyz)), -0.4)
             + 0.16 * sin(time * 2.3 + spike.w + shape.z);
  float length_ = shape.x * pull * (1.0 - shape.y);
  float wave = 0.022 * sin(4.0 * n.x + time * 1.3 + shape.z) * sin(3.0 * n.y - time + shape.z);
  float r = 1.0 + wave + length_ * pow(s, 2.1);
  float slope = length_ * 2.1 / ${REACH.toFixed(3)} * pow(s, 1.1);
  vec3 side = (spike.xyz - d * n) / max(sqrt(1.0 - d * d), 1e-3);
  vec3 bump = n * r - side * slope;
  float turn = atan(n.z, n.x);
  float edge = 1.0 + shape.y * (0.16 * sin(3.0 * turn + shape.z) + 0.09 * sin(5.0 * turn - 2.0 * shape.z));
  vec3 squash = vec3(mix(1.0, 1.6, shape.y) * edge, mix(1.0, 0.07, shape.y), mix(1.0, 1.6, shape.y) * edge);
  world = place.xyz + n * r * squash * place.w;
  normal = normalize(bump / squash);
  white = shape.w;
  world.y *= flip;
  normal.y *= flip;
  gl_Position = camera * vec4(world, 1.0);
}`;

const BODY_FRAGMENT = `#version 300 es
precision highp float;
in vec3 world, normal;
in float white;
uniform vec3 eye;
out vec4 color;
float box(vec2 p, vec2 at, vec2 size, float soft) {
  vec2 q = smoothstep(size + soft, size, abs(p - at));
  return q.x * q.y;
}
// A photo studio: one large lamp above, two strips at the sides, red walls.
vec3 studio(vec3 r) {
  vec3 light = mix(vec3(0.30, 0.02, 0.005), vec3(0.10, 0.008, 0.002), smoothstep(-0.9, 0.3, r.y));
  if (r.y > 0.0) light += vec3(16.0) * box(r.xz / (r.y + 0.35), vec2(-0.25, 0.1), vec2(0.42, 0.3), 0.12);
  float turn = atan(r.x, r.z);
  light += vec3(12.0) * box(vec2(turn, r.y), vec2(1.45, 0.15), vec2(0.1, 0.5), 0.07);
  light += vec3(6.0, 5.0, 4.8) * box(vec2(turn, r.y), vec2(-1.75, 0.1), vec2(0.16, 0.45), 0.1);
  return light;
}
void main() {
  vec3 v = normalize(eye - world), n = normalize(normal);
  float facing = max(dot(n, v), 0.0);
  float mirror = 0.06 + 0.7 * pow(1.0 - facing, 4.0);
  vec3 base = mix(vec3(0.0035, 0.003, 0.003), vec3(0.9), white) * (0.55 + 0.45 * n.y);
  vec3 c = base + studio(reflect(-v, n)) * mirror;
  c = c / (1.0 + 0.18 * c);
  color = vec4(pow(c, vec3(1.0 / 2.2)), 1.0);
}`;

const FLOOR_VERTEX = `#version 300 es
precision highp float;
uniform mat4 camera;
out vec2 at;
void main() {
  at = vec2(gl_VertexID % 2, gl_VertexID / 2) * 60.0 - 30.0;
  gl_Position = camera * vec4(at.x, 0.0, at.y, 1.0);
}`;

const FLOOR_FRAGMENT = `#version 300 es
precision highp float;
in vec2 at;
uniform vec4 bodies[${MAX_BODIES}];
uniform vec3 red;
out vec4 color;
void main() {
  float light = 1.0;
  for (int i = 0; i < ${MAX_BODIES}; i++) {
    vec4 b = bodies[i];
    if (b.w <= 0.0) break;
    vec2 away = at - b.xz - vec2(0.22, 0.12) * b.y;
    float spread = b.w * (0.8 + 0.55 * b.y);
    light *= 1.0 - 0.62 / (1.0 + 0.6 * b.y) * exp(-dot(away, away) / (spread * spread));
  }
  float near = smoothstep(9.0, 2.0, length(at));
  color = vec4(red * light, mix(1.0, 0.8, near));
}`;

function program(gl, vertex, fragment) {
  const p = gl.createProgram();
  for (const [type, source] of [[gl.VERTEX_SHADER, vertex], [gl.FRAGMENT_SHADER, fragment]]) {
    const shader = gl.createShader(type);
    gl.shaderSource(shader, source);
    gl.compileShader(shader);
    gl.attachShader(p, shader);
  }
  gl.linkProgram(p);
  if (!gl.getProgramParameter(p, gl.LINK_STATUS)) throw new Error(gl.getProgramInfoLog(p) || "shader failed");
  const at = {};
  const count = gl.getProgramParameter(p, gl.ACTIVE_UNIFORMS);
  for (let i = 0; i < count; i++) {
    const { name } = gl.getActiveUniform(p, i);
    at[name.replace("[0]", "")] = gl.getUniformLocation(p, name);
  }
  return { p, at };
}

/** A sphere from a subdivided icosahedron, with the nearest spike per point. */
function sphere(detail) {
  const g = (1 + Math.sqrt(5)) / 2;
  const points = [];
  const add = (x, y, z) => {
    const l = Math.hypot(x, y, z);
    return points.push([x / l, y / l, z / l]) - 1;
  };
  for (const [a, b] of [[-1, g], [1, g], [-1, -g], [1, -g]]) add(a, b, 0);
  for (const [a, b] of [[-1, g], [1, g], [-1, -g], [1, -g]]) add(0, a, b);
  for (const [a, b] of [[-1, g], [1, g], [-1, -g], [1, -g]]) add(b, 0, a);
  let faces = [
    [0, 11, 5], [0, 5, 1], [0, 1, 7], [0, 7, 10], [0, 10, 11], [1, 5, 9], [5, 11, 4], [11, 10, 2], [10, 7, 6], [7, 1, 8],
    [3, 9, 4], [3, 4, 2], [3, 2, 6], [3, 6, 8], [3, 8, 9], [4, 9, 5], [2, 4, 11], [6, 2, 10], [8, 6, 7], [9, 8, 1],
  ];
  for (let i = 0; i < detail; i++) {
    const middles = new Map();
    const middle = (a, b) => {
      const key = a < b ? a * 1e6 + b : b * 1e6 + a;
      let m = middles.get(key);
      if (m === undefined) {
        const [p, q] = [points[a], points[b]];
        m = add(p[0] + q[0], p[1] + q[1], p[2] + q[2]);
        middles.set(key, m);
      }
      return m;
    };
    faces = faces.flatMap(([a, b, c]) => {
      const [x, y, z] = [middle(a, b), middle(b, c), middle(c, a)];
      return [[a, x, z], [b, y, x], [c, z, y], [x, y, z]];
    });
  }
  const axes = Array.from({ length: SPIKES }, (_, i) => {
    const y = 1 - (2 * i + 1) / SPIKES;
    const turn = i * Math.PI * (3 - Math.sqrt(5));
    const r = Math.sqrt(1 - y * y);
    return [r * Math.cos(turn), y, r * Math.sin(turn), (i * 2.399) % 6.283];
  });
  const data = new Float32Array(points.length * 7);
  points.forEach((p, i) => {
    let best = axes[0];
    let most = -2;
    for (const a of axes) {
      const d = p[0] * a[0] + p[1] * a[1] + p[2] * a[2];
      if (d > most) [most, best] = [d, a];
    }
    data.set([...p, ...best], i * 7);
  });
  return { data, index: new Uint32Array(faces.flat()) };
}

function multiply(a, b) {
  const out = new Float32Array(16);
  for (let c = 0; c < 4; c++) {
    for (let r = 0; r < 4; r++) {
      for (let k = 0; k < 4; k++) out[c * 4 + r] += a[k * 4 + r] * b[c * 4 + k];
    }
  }
  return out;
}

/** Camera matrix. `shift` moves the picture within the canvas (-1 to 1). */
function view(eye, target, fov, aspect, shift) {
  const unit = (v) => v.map((x) => x / Math.hypot(...v));
  const cross = (a, b) => [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
  const dot = (a, b) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
  const z = unit(eye.map((e, i) => e - target[i]));
  const x = unit(cross([0, 1, 0], z));
  const y = cross(z, x);
  const f = 1 / Math.tan(fov / 2);
  const [near, far] = [0.5, 80];
  const lens = [f / aspect, 0, 0, 0, 0, f, 0, 0, -shift[0], -shift[1], (far + near) / (near - far), -1, 0, 0, (2 * far * near) / (near - far), 0];
  const place = [x[0], y[0], z[0], 0, x[1], y[1], z[1], 0, x[2], y[2], z[2], 0, -dot(x, eye), -dot(y, eye), -dot(z, eye), 1];
  return multiply(lens, place);
}

/** Throws if the browser has no WebGL2. */
export function createScene(canvas, detail) {
  const gl = canvas.getContext("webgl2", { antialias: true, alpha: false, powerPreference: "low-power" });
  if (!gl) throw new Error("no WebGL2");
  const body = program(gl, BODY_VERTEX, BODY_FRAGMENT);
  const floor = program(gl, FLOOR_VERTEX, FLOOR_FRAGMENT);
  const empty = gl.createVertexArray();

  function mesh(level) {
    const { data, index } = sphere(level);
    const vao = gl.createVertexArray();
    gl.bindVertexArray(vao);
    gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
    gl.bufferData(gl.ARRAY_BUFFER, data, gl.STATIC_DRAW);
    gl.enableVertexAttribArray(0);
    gl.vertexAttribPointer(0, 3, gl.FLOAT, false, 28, 0);
    gl.enableVertexAttribArray(1);
    gl.vertexAttribPointer(1, 4, gl.FLOAT, false, 28, 12);
    gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, gl.createBuffer());
    gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, index, gl.STATIC_DRAW);
    const instances = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, instances);
    for (const slot of [2, 3]) {
      gl.enableVertexAttribArray(slot);
      gl.vertexAttribPointer(slot, 4, gl.FLOAT, false, 32, (slot - 2) * 16);
      gl.vertexAttribDivisor(slot, 1);
    }
    return { vao, instances, size: index.length };
  }
  const large = mesh(detail);
  const small = mesh(2);

  function fill(target, items) {
    const data = new Float32Array(items.length * 8);
    items.forEach((b, i) => data.set([b.x, b.y, b.z, b.r, b.spikes ?? 0, b.collapse ?? 0, b.seed ?? 0, b.white ?? 0], i * 8));
    gl.bindBuffer(gl.ARRAY_BUFFER, target.instances);
    gl.bufferData(gl.ARRAY_BUFFER, data, gl.DYNAMIC_DRAW);
  }

  function paint(target, count) {
    if (count === 0) return;
    gl.bindVertexArray(target.vao);
    gl.drawElementsInstanced(gl.TRIANGLES, target.size, gl.UNSIGNED_INT, 0, count);
  }

  let camera = new Float32Array(16);

  return {
    /** Draws one picture. `nodes` and `drops` are {x, y, z, r, ...}. */
    draw({ nodes, drops, eye, target, fov, shift, magnet, time }) {
      camera = view(eye, target, fov, canvas.width / canvas.height, shift);
      gl.viewport(0, 0, canvas.width, canvas.height);
      gl.clearColor(...RED, 1);
      gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
      fill(large, nodes);
      fill(small, drops);

      const bodies = (flip) => {
        gl.enable(gl.DEPTH_TEST);
        gl.disable(gl.BLEND);
        gl.useProgram(body.p);
        gl.uniformMatrix4fv(body.at.camera, false, camera);
        gl.uniform3fv(body.at.magnet, magnet);
        gl.uniform3fv(body.at.eye, eye);
        gl.uniform1f(body.at.time, time);
        gl.uniform1f(body.at.flip, flip);
        paint(large, nodes.length);
        paint(small, drops.length);
      };

      bodies(-1); // the reflection, seen through the floor
      gl.disable(gl.DEPTH_TEST);
      gl.enable(gl.BLEND);
      gl.blendFunc(gl.SRC_ALPHA, gl.ONE_MINUS_SRC_ALPHA);
      gl.useProgram(floor.p);
      gl.uniformMatrix4fv(floor.at.camera, false, camera);
      gl.uniform3fv(floor.at.red, RED);
      const shadows = new Float32Array(MAX_BODIES * 4);
      nodes.concat(drops).slice(0, MAX_BODIES).forEach((b, i) => {
        shadows.set([b.x, b.y, b.z, b.r * (1 + 0.6 * (b.collapse ?? 0))], i * 4);
      });
      gl.uniform4fv(floor.at.bodies, shadows);
      gl.bindVertexArray(empty);
      gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
      gl.clear(gl.DEPTH_BUFFER_BIT);
      bodies(1);
    },
    /** Where a point is on the canvas, as fractions from its top left. */
    project(x, y, z) {
      const c = camera;
      const w = c[3] * x + c[7] * y + c[11] * z + c[15];
      return [0.5 + (c[0] * x + c[4] * y + c[8] * z + c[12]) / w / 2, 0.5 - (c[1] * x + c[5] * y + c[9] * z + c[13]) / w / 2];
    },
  };
}
