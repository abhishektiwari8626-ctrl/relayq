// The machine room of the product page, drawn with dots. It shows a running Relay:
// - PostgreSQL has one dot for each event. Gray waits, blue is being sent, ice is delivered.
// - A worker has four rows, one for each job it can hold, which fill up while it sends.
//   If it crashes, they turn coral and burn down until the lease runs out.
// - A receiver lights a dot for each webhook that arrives, violet if it had it already.

const CALM = matchMedia("(prefers-reduced-motion: reduce)");
const TRIP = 420; // milliseconds from one box to the next
const FALL = 1_100;

export class Field {
  constructor(room, relay) {
    this.room = room;
    this.relay = relay;
    this.canvas = room.querySelector("canvas");
    this.pen = this.canvas.getContext("2d");
    this.trips = []; // {from, to, at, color}
    this.falling = []; // dots of a worker that crashed
    this.arrived = { r1: [], r2: [], r3: [] }; // {at, twice}, the newest last
    const style = getComputedStyle(room);
    const color = (name) => style.getPropertyValue(name).trim();
    this.colors = { off: color("--off"), go: color("--go"), lit: color("--lit"), bad: color("--bad"), twice: color("--twice"), wait: "#8791a8", white: "#ffffff" };
    this.measure();
  }

  // Everything is on one grid of dots, so that boxes and wires line up.
  measure() {
    const { width, height, left, top } = this.room.getBoundingClientRect();
    const small = width < 480;
    this.pitch = small ? 4 : 6;
    this.dot = small ? 3 : 4;
    const density = Math.min(devicePixelRatio || 1, 2);
    this.canvas.width = width * density;
    this.canvas.height = height * density;
    this.pen.setTransform(density, 0, 0, density, 0, 0);
    this.size = [width, height];
    this.boxes = {};
    for (const node of this.room.querySelectorAll("[data-leds]")) {
      const inner = node.getBoundingClientRect();
      const outer = node.parentElement.getBoundingClientRect();
      const columns = Math.floor((inner.width + this.pitch - this.dot) / this.pitch);
      const rows = Math.floor((inner.height + this.pitch - this.dot) / this.pitch);
      this.boxes[node.dataset.leds] = {
        columns, rows,
        x: Math.round(inner.left - left + (inner.width - columns * this.pitch + this.pitch - this.dot) / 2),
        y: Math.round(inner.top - top + (inner.height - rows * this.pitch + this.pitch - this.dot) / 2),
        in: [outer.left - left, outer.top - top + outer.height / 2],
        out: [outer.right - left, outer.top - top + outer.height / 2],
      };
    }
  }

  // What the relay tells about: a job was taken, a webhook arrived, a worker crashed.
  took(worker) {
    this.travel("store", worker, "go");
  }
  sent(worker, receiver, twice) {
    this.travel(worker, receiver, twice ? "twice" : "lit");
    const list = this.arrived[receiver];
    list.push({ at: this.relay.time + (CALM.matches ? 0 : TRIP), twice });
    if (list.length > 2_000) list.splice(0, 1_000);
  }
  crashed(worker) {
    if (CALM.matches) return;
    const box = this.boxes[worker];
    for (let row = 0; row < box.rows; row++) {
      for (let column = 0; column < box.columns; column++) {
        if (Math.random() > 0.45) continue;
        this.falling.push({
          x: box.x + column * this.pitch, y: box.y + row * this.pitch, at: this.relay.time,
          vx: (Math.random() - 0.5) * 0.16, vy: -Math.random() * 0.16,
        });
      }
    }
  }
  travel(from, to, color) {
    if (!CALM.matches) this.trips.push({ from, to, color, at: this.relay.time });
  }

  square(x, y, color, alpha = 1, size = this.dot) {
    this.pen.globalAlpha = alpha;
    this.pen.fillStyle = this.colors[color];
    this.pen.fillRect(x, y, size, size);
  }
  cell(box, index, color, alpha) {
    const column = index % box.columns;
    this.square(box.x + column * this.pitch, box.y + Math.floor(index / box.columns) * this.pitch, color, alpha);
  }

  // From the right side of one box to the left side of the next, around one corner.
  wire(from, to) {
    const [x1, y1] = this.boxes[from].out;
    const [x2, y2] = this.boxes[to].in;
    const start = from === "store" ? y2 : y1; // the database is as tall as all of them
    const middle = Math.round((x1 + x2) / 2);
    return [[x1, start], [middle, start], [middle, y2], [x2, y2]];
  }
  along(points, part) {
    const lengths = points.slice(1).map(([x, y], i) => Math.abs(x - points[i][0]) + Math.abs(y - points[i][1]));
    let rest = part * lengths.reduce((a, b) => a + b);
    for (let i = 0; i < lengths.length; i++) {
      if (rest <= lengths[i] || i === lengths.length - 1) {
        const t = lengths[i] ? Math.min(1, rest / lengths[i]) : 0;
        return [0, 1].map((k) => points[i][k] + (points[i + 1][k] - points[i][k]) * t);
      }
      rest -= lengths[i];
    }
  }

  draw() {
    const { pen, relay, boxes, pitch, dot } = this;
    const now = relay.time;
    pen.clearRect(0, 0, ...this.size);

    // Wires
    for (const w of ["w1", "w2", "w3"]) {
      const [[x1, y], , , [x2]] = this.wire("store", w);
      for (let x = x1 + 4; x < x2 - 2; x += pitch) this.square(x, y - 1, "off", 1, 2);
    }
    const [, right] = boxes.w1.out;
    const middle = Math.round((boxes.w1.out[0] + boxes.r1.in[0]) / 2);
    for (const n of [1, 2, 3]) {
      const y = boxes[`w${n}`].out[1];
      for (let x = boxes.w1.out[0] + 4; x < boxes.r1.in[0] - 2; x += pitch) this.square(x, y - 1, "off", 1, 2);
    }
    for (let y = right; y < boxes.w3.out[1]; y += pitch) this.square(middle - 1, y, "off", 1, 2);

    // One dot for each event, in the order in which they came
    const store = boxes.store;
    const room = store.columns * store.rows;
    const newest = relay.jobs;
    for (let i = 0; i < room; i++) this.cell(store, i, "off");
    for (const job of relay.known) {
      if (job.id <= newest - room + store.columns) continue; // makes room for the next ones
      const colors = { waiting: "wait", running: "go", delivered: "lit" };
      const fresh = now - job.changed < 260 && !CALM.matches;
      this.cell(store, (job.id - 1) % room, fresh ? "white" : colors[job.state], job.state === "delivered" && !fresh ? 0.62 : 1);
    }

    // Workers
    for (const worker of relay.workers) {
      const box = boxes[worker.id];
      const thick = Math.max(1, Math.floor((box.rows - 3) / 4));
      const between = thick + Math.max(1, Math.floor((box.rows - 4 * thick) / 3));
      const dead = relay.isDead(worker);
      const held = new Map(relay.held(worker).map((a) => [a.slot, a]));
      for (let slot = 0; slot < 4; slot++) {
        const a = held.get(slot);
        const lost = a && (dead || a.abandoned);
        const part = !a ? 0 : lost ? Math.max(0, (a.lease - now) / relay.lease) : Math.min(1, (now - a.start) / (a.until - a.start));
        const lit = Math.ceil(part * box.columns);
        for (let row = slot * between; row < slot * between + thick; row++) {
          for (let column = 0; column < box.columns; column++) {
            const on = column < lit;
            const head = on && !lost && column === lit - 1;
            this.cell(box, row * box.columns + column, on ? (lost ? "bad" : head ? "white" : "go") : "off", dead && !on ? 0.5 : 1);
          }
        }
      }
    }

    // Receivers
    for (const [name, list] of Object.entries(this.arrived)) {
      const box = boxes[name];
      const space = box.columns * box.rows;
      for (let i = 0; i < space; i++) this.cell(box, i, "off");
      const first = Math.max(0, list.length - space + box.columns);
      const offset = this.dropped?.[name] ?? 0;
      for (let i = first; i < list.length; i++) {
        const age = now - list[i].at;
        if (age < 0) continue;
        this.cell(box, (i + offset) % space, age < 200 && !CALM.matches ? "white" : list[i].twice ? "twice" : "lit", list[i].twice || age < 200 ? 1 : 0.4 + 0.6 * Math.exp(-age / 2_500));
      }
    }

    // What is on its way
    this.trips = this.trips.filter((t) => now - t.at < TRIP);
    for (const trip of this.trips) {
      const points = this.wire(trip.from, trip.to);
      for (let tail = 3; tail >= 0; tail--) {
        const part = (now - trip.at) / TRIP - tail * 0.07;
        if (part < 0) continue;
        const [x, y] = this.along(points, part);
        this.square(x - dot / 2, y - dot / 2, trip.color, 1 - tail * 0.25);
      }
    }
    this.falling = this.falling.filter((f) => now - f.at < FALL);
    for (const f of this.falling) {
      const t = now - f.at;
      this.square(f.x + f.vx * t, f.y + f.vy * t + 0.00042 * t * t, "bad", 1 - t / FALL);
    }
    pen.globalAlpha = 1;
  }
}
