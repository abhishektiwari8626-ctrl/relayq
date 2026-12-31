// Draws who held which job, and when. Workers are lanes and jobs are batons. Yellow bars are
// running, and the thin line after "now" is the time the worker has left to renew its lease.
// When a worker dies, those lines run out and its jobs move to another lane.
//
// The dashboard feeds it with what the database says, the product page with a simulation.
// The picture is rebuilt often, so every animation starts "this long ago" instead of from
// the beginning, and goes on where it was.

const SVG = "http://www.w3.org/2000/svg";

function el(name, attributes = {}, text) {
  const node = document.createElementNS(SVG, name);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  if (text !== undefined) node.textContent = text;
  return node;
}

export const count = (n, noun) => `${n} ${noun}${n === 1 ? "" : "s"}`;
export const list = (names) =>
  names.length < 2 ? names.join("") : `${names.slice(0, -1).join(", ")} and ${names.at(-1)}`;
const id = (attempt) => `${attempt.job}:${attempt.run}`;

// Which attempt took over from an attempt whose worker was lost.
function findPasses(attempts) {
  const byJob = Map.groupBy(attempts, (a) => a.job);
  return attempts
    .filter((a) => a.outcome === "lease_expired")
    .map((from) => {
      const later = byJob.get(from.job).filter((a) => a.run > from.run);
      return { from, to: later.sort((a, b) => a.run - b.run)[0] };
    })
    .filter((pass) => pass.to);
}

function describe(passes) {
  if (!passes.length) return "";
  const last = passes.reduce((a, b) => (a.to.start > b.to.start ? a : b)).from.worker;
  const same = passes.filter((p) => p.from.worker === last);
  const takers = [...new Set(same.map((p) => p.to.name))];
  return `${same[0].from.name} went silent. ${count(new Set(same.map((p) => p.from.job)).size, "job")} moved to ${list(takers)}.`;
}

export class Track {
  // now: the current time in the data's clock, in milliseconds.
  constructor(box, { now, past = 60_000, ticks = [60, 45, 30, 15], future = 5_000, bar = 12, step = 16, lane = 64 }) {
    Object.assign(this, { box, now, past, ticks, future, bar, step, lane });
    this.calm = matchMedia("(prefers-reduced-motion: reduce)");
    this.lanes = []; // workers, in the order in which they appeared
    this.rows = new Map(); // "job:run" -> row in its lane, so bars never jump
    this.noticed = new Map(); // what has happened -> when this page noticed it
    this.picture = null;
    this.attempts = null;
  }

  // Milliseconds since this page first saw it. What was there from the start is old.
  since(key) {
    if (!this.noticed.has(key)) this.noticed.set(key, this.picture ? performance.now() : -Infinity);
    return performance.now() - this.noticed.get(key);
  }

  // Puts attempts that overlap in time below each other.
  assignRows(attempts) {
    const seen = new Set(attempts.map(id));
    for (const key of this.rows.keys()) if (!seen.has(key)) this.rows.delete(key);
    const heights = new Map();
    for (const [worker, own] of Map.groupBy(attempts, (a) => a.worker)) {
      const taken = []; // per row, the attempts in it
      const gap = this.past / 400;
      const fits = (row, a) =>
        (taken[row] ?? []).every((b) => (b.end ?? Infinity) + gap < a.start || (a.end ?? Infinity) + gap < b.start);
      const put = (row, a) => (taken[row] ??= []).push(a);
      for (const a of own) if (this.rows.has(id(a))) put(this.rows.get(id(a)), a);
      for (const a of own) {
        if (this.rows.has(id(a))) continue;
        let row = 0;
        while (!fits(row, a)) row++;
        this.rows.set(id(a), row);
        put(row, a);
      }
      heights.set(worker, taken.length);
    }
    return heights;
  }

  // Returns a sentence about the last handover. `down` are workers known to be dead.
  draw(all = this.attempts, down = new Set()) {
    const { box, past } = this;
    this.attempts = all;
    const now = this.now();
    const attempts = all.filter((a) => (a.end ?? now) > now - past);
    const width = box.clientWidth;
    const gutter = parseFloat(getComputedStyle(box).getPropertyValue("--edge")) || 16;
    const narrow = width < 640;
    const left = gutter + (narrow ? 100 : 150);

    this.lanes = this.lanes.filter((w) => attempts.some((a) => a.worker === w));
    for (const a of attempts) if (!this.lanes.includes(a.worker)) this.lanes.push(a.worker);
    if (!this.lanes.length) {
      this.picture = null;
      const text = document.createElement("p");
      text.className = "nobody";
      text.textContent = `No worker has done anything in the last ${past / 1000} seconds.`;
      box.querySelector("svg, .nobody")?.remove();
      box.append(text);
      return "";
    }

    const longest = Math.max(0, ...attempts.map((a) => (a.lease ?? 0) - now));
    this.future = Math.max(this.future, Math.min(longest * 1.1, 45_000));
    const scale = (width - left - 12) / (past + this.future);
    const nowX = left + past * scale;
    const heights = this.assignRows(attempts);

    const top = 26;
    const tops = new Map();
    let y = top;
    for (const worker of this.lanes) {
      tops.set(worker, y);
      y += Math.max(this.lane, heights.get(worker) * this.step + 16);
    }
    const height = y + 1;
    const svg = el("svg", { viewBox: `0 0 ${width} ${height}`, height, "aria-hidden": "true" });

    const clip = el("clipPath", { id: "plot" });
    clip.append(el("rect", { x: left - 6, y: 0, width: width - left + 6, height }));
    svg.append(clip);

    for (const worker of this.lanes) {
      const laneTop = tops.get(worker);
      const own = attempts.filter((a) => a.worker === worker);
      const last = own.reduce((a, b) => ((a.end ?? Infinity) >= (b.end ?? Infinity) ? a : b));
      const running = own.filter((a) => !a.outcome).length;
      const gone = down.has(worker) || last.outcome === "lease_expired";
      const lane = el("g", { class: gone ? "lane gone" : "lane" });
      if (gone) {
        const next = this.lanes[this.lanes.indexOf(worker) + 1];
        const bottom = next === undefined ? height - 1 : tops.get(next);
        const fill = el("rect", { class: "lane-fill", x: 0, y: laneTop, width, height: bottom - laneTop });
        this.animate(fill, `gone ${worker} ${last.start}`);
        lane.append(fill);
      }
      lane.append(el("line", { class: "lane-line", x1: 0, x2: width, y1: laneTop, y2: laneTop }));
      lane.append(el("text", { class: "lane-name", x: gutter, y: laneTop + 27 }, own[0].name));
      const note = gone ? "went silent" : running ? count(running, "job") : "idle";
      lane.append(el("text", { class: "lane-note", x: gutter, y: laneTop + 46 }, note));
      svg.append(lane);
    }
    svg.append(el("line", { class: "lane-line", x1: 0, x2: width, y1: height - 1, y2: height - 1 }));
    for (const back of narrow ? this.ticks.filter((_, i) => i % 2 === 0) : this.ticks) {
      svg.append(el("text", { class: "tick", x: nowX - back * 1000 * scale, y: 15 }, `${back} s ago`));
    }
    svg.append(el("text", { class: "tick", x: nowX, y: 15, "text-anchor": "middle" }, "now"));

    // Drawn as if it were `base` o'clock. Each frame only shifts it to the left.
    const base = now;
    const X = (time) => nowX + (time - base) * scale;
    const Y = (a) => tops.get(a.worker) + 9 + this.rows.get(id(a)) * this.step;
    const plot = el("g", { "clip-path": "url(#plot)" });
    const moving = el("g");
    const sparks = el("g");
    plot.append(moving, sparks);
    svg.append(plot);

    const passes = findPasses(attempts);
    const takenOver = new Set(passes.map((p) => id(p.to)));
    const growing = [];
    for (const a of attempts) {
      const group = el("g", { class: "baton" });
      group.attempt = a;
      const start = X(a.start);
      const middle = Y(a) + this.bar / 2;
      const state = a.outcome ?? "running";
      const bar = el("rect", {
        class: `bar ${state}${takenOver.has(id(a)) ? " taken-over" : ""}`, x: start, y: Y(a),
        height: this.bar, rx: this.bar / 4, width: Math.max(4, X(a.end ?? now) - start),
      });
      group.append(bar);
      if (!a.outcome) {
        const silent = down.has(a.worker);
        const tail = el("path", { class: silent ? "tail silent" : "tail" });
        const head = el("circle", { class: "head", cy: middle, r: this.bar / 2 - 2.5 });
        group.append(tail, head);
        growing.push({ a, bar, tail, head, start, middle, silent });
      }
      if (state === "succeeded" && this.since(`end ${id(a)}`) < 700) {
        const spark = el("circle", { class: "spark", cx: nowX, cy: middle, r: this.bar / 2 - 1 });
        spark.style.setProperty("--go", `${width - nowX + 20}px`);
        this.animate(spark, `end ${id(a)}`);
        sparks.append(spark);
      }
      moving.append(group);
    }
    for (const { from, to } of passes) {
      const [x1, y1] = [X(from.end), Y(from) + this.bar / 2];
      const [x2, y2] = [X(to.start), Y(to) + this.bar / 2];
      const bend = Math.max(14, (x2 - x1) / 2);
      const pass = el("path", { class: "pass", pathLength: 1, d: `M${x1} ${y1}C${x1 + bend} ${y1} ${x2 - bend} ${y2} ${x2} ${y2}` });
      this.animate(pass, `pass ${id(to)}`);
      moving.append(pass, el("circle", { class: "pass-end", cx: x1, cy: y1, r: 3 }));
    }
    svg.append(el("line", { class: "now", x1: nowX, x2: nowX, y1: top - 5, y2: height }));

    this.picture = { moving, growing, base, scale, X };
    box.querySelector("svg, .nobody")?.remove();
    box.prepend(svg);
    this.onlayout?.(tops);
    this.move();
    if (this.noticed.size > 2000) this.noticed = new Map([...this.noticed].slice(-1000));
    return describe(passes);
  }

  animate(node, key) {
    node.style.setProperty("--since", `${-Math.min(this.since(key), 1e6)}ms`);
  }

  // Shifts the picture to the present. Cheap enough for every frame.
  move() {
    if (!this.picture) return;
    const { moving, growing, base, scale, X } = this.picture;
    const now = this.now();
    moving.setAttribute("transform", `translate(${-(now - base) * scale})`);
    for (const { a, bar, tail, head, start, middle, silent } of growing) {
      const end = X(now);
      bar.setAttribute("width", Math.max(4, end - start));
      head.setAttribute("cx", end - this.bar / 2);
      head.setAttribute("visibility", silent || end - start < this.bar ? "hidden" : "visible");
      const lease = X(Math.max(now, a.lease ?? now));
      tail.setAttribute("d", `M${end} ${middle}H${lease}M${lease} ${middle - 4}v8`);
    }
  }

  // Which attempt an event on the page belongs to.
  static attemptAt(event) {
    return event.target.closest?.(".baton")?.attempt;
  }
}
