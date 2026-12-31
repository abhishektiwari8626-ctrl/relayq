// Keeps the board up to date and draws the track. The track shows when each worker held
// which job. White bars are running, and the thin line after "now" is the time the worker
// has left to renew its lease. When a worker dies, those lines run out and its jobs move.

const PAST = 60_000;
const POLL = 1_000;
const LANE = 64;
const BAR = 12;
const STEP = 16; // from one bar to the one below it
const SVG = "http://www.w3.org/2000/svg";

const box = document.getElementById("track");
const handover = document.getElementById("handover");
const stale = document.getElementById("stale");
const pause = document.getElementById("pause");
const calm = matchMedia("(prefers-reduced-motion: reduce)");

let data = null;
let clock = 0; // server time minus performance.now()
let frozen = 0; // server time at which the picture stopped, or 0
let future = 5_000; // how much time after "now" fits on the track, never shrinks
let lanes = []; // worker names, in the order in which they appeared
const rows = new Map(); // "job:run" -> row in its lane, so bars never jump
let picture = null;

function el(name, attributes = {}, text) {
  const node = document.createElementNS(SVG, name);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  if (text !== undefined) node.textContent = text;
  return node;
}

const id = (attempt) => `${attempt.job}:${attempt.run}`;
const serverNow = () => frozen || performance.now() + clock;
const count = (n, noun) => `${n} ${noun}${n === 1 ? "" : "s"}`;
const list = (names) =>
  names.length < 2 ? names.join("") : `${names.slice(0, -1).join(", ")} and ${names.at(-1)}`;

function visibleAttempts(now) {
  return data.track.filter((a) => (a.end ?? now) > now - PAST);
}

// Puts attempts that overlap in time below each other.
function assignRows(attempts, now) {
  const seen = new Set(attempts.map(id));
  for (const key of rows.keys()) if (!seen.has(key)) rows.delete(key);
  const byWorker = Map.groupBy(attempts, (a) => a.worker);
  const heights = new Map();
  for (const [worker, own] of byWorker) {
    const taken = []; // per row, the attempts in it
    const fits = (row, a) =>
      (taken[row] ?? []).every((b) => (b.end ?? Infinity) + 150 < a.start || (a.end ?? Infinity) + 150 < b.start);
    const put = (row, a) => (taken[row] ??= []).push(a);
    for (const a of own) if (rows.has(id(a))) put(rows.get(id(a)), a);
    for (const a of own) {
      if (rows.has(id(a))) continue;
      let row = 0;
      while (!fits(row, a)) row++;
      rows.set(id(a), row);
      put(row, a);
    }
    heights.set(worker, taken.length);
  }
  return heights;
}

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

function build() {
  const now = serverNow();
  const attempts = visibleAttempts(now);
  const width = box.clientWidth;
  const gutter = parseFloat(getComputedStyle(box.previousElementSibling).paddingLeft);
  const left = gutter + (width < 640 ? 100 : 150);

  lanes = lanes.filter((w) => attempts.some((a) => a.worker === w));
  for (const a of attempts) if (!lanes.includes(a.worker)) lanes.push(a.worker);
  if (!lanes.length) {
    picture = null;
    const text = document.createElement("p");
    text.className = "nobody";
    text.textContent = "No worker has done anything in the last 60 seconds.";
    box.replaceChildren(text);
    handover.textContent = "";
    return;
  }

  const longest = Math.max(0, ...attempts.map((a) => (a.lease ?? 0) - now));
  future = Math.max(future, Math.min(longest * 1.1, 45_000));
  const scale = (width - left - 12) / (PAST + future);
  const nowX = left + PAST * scale;
  const heights = assignRows(attempts, now);

  const top = 26;
  const tops = new Map();
  let y = top;
  for (const worker of lanes) {
    tops.set(worker, y);
    y += Math.max(LANE, heights.get(worker) * STEP + 16);
  }
  const height = y + 1;
  const svg = el("svg", { viewBox: `0 0 ${width} ${height}`, height, "aria-hidden": "true" });

  const clip = el("clipPath", { id: "plot" });
  clip.append(el("rect", { x: left - 6, y: 0, width: width - left + 6, height }));
  svg.append(clip);
  for (const back of width < 640 ? [60, 30] : [60, 45, 30, 15]) {
    svg.append(el("text", { class: "tick", x: nowX - back * 1000 * scale, y: 15 }, `${back} s ago`));
  }
  svg.append(el("text", { class: "tick", x: nowX, y: 15, "text-anchor": "middle" }, "now"));

  for (const worker of lanes) {
    const laneTop = tops.get(worker);
    const own = attempts.filter((a) => a.worker === worker);
    const last = own.reduce((a, b) => ((a.end ?? Infinity) >= (b.end ?? Infinity) ? a : b));
    const running = own.filter((a) => !a.outcome).length;
    const gone = last.outcome === "lease_expired";
    const lane = el("g", { class: gone ? "lane gone" : "lane" });
    lane.append(el("line", { class: "lane-line", x1: 0, x2: width, y1: laneTop, y2: laneTop }));
    lane.append(el("text", { class: "lane-name", x: gutter, y: laneTop + 27 }, own[0].name));
    const note = gone ? "went silent" : running ? count(running, "job") : "idle";
    lane.append(el("text", { class: "lane-note", x: gutter, y: laneTop + 46 }, note));
    svg.append(lane);
  }
  svg.append(el("line", { class: "lane-line", x1: 0, x2: width, y1: height - 1, y2: height - 1 }));

  // Drawn as if it were `base` o'clock. Each frame only shifts it to the left.
  const base = now;
  const X = (time) => nowX + (time - base) * scale;
  const Y = (a) => tops.get(a.worker) + 9 + rows.get(id(a)) * STEP;
  const plot = el("g", { "clip-path": "url(#plot)" });
  const moving = el("g");
  plot.append(moving);
  svg.append(plot);

  const passes = findPasses(attempts);
  const takenOver = new Set(passes.map((p) => id(p.to)));
  const growing = [];
  for (const a of attempts) {
    const group = el("g", { class: "baton" });
    group.attempt = a;
    const start = X(a.start);
    const state = a.outcome ?? "running";
    const bar = el("rect", {
      class: `bar ${state}${takenOver.has(id(a)) ? " taken-over" : ""}`, x: start, y: Y(a), height: BAR, rx: 3,
      width: Math.max(4, X(a.end ?? now) - start),
    });
    group.append(bar);
    if (!a.outcome) {
      const middle = Y(a) + BAR / 2;
      const tail = el("path", { class: "tail" });
      group.append(tail);
      growing.push({ a, bar, tail, start, middle });
    }
    moving.append(group);
  }
  for (const { from, to } of passes) {
    const [x1, y1] = [X(from.end), Y(from) + BAR / 2];
    const [x2, y2] = [X(to.start), Y(to) + BAR / 2];
    const bend = Math.max(14, (x2 - x1) / 2);
    moving.append(el("path", { class: "pass", d: `M${x1} ${y1}C${x1 + bend} ${y1} ${x2 - bend} ${y2} ${x2} ${y2}` }));
    moving.append(el("circle", { class: "pass-end", cx: x1, cy: y1, r: 3 }));
  }
  svg.append(el("line", { class: "now", x1: nowX, x2: nowX, y1: top - 5, y2: height }));

  picture = { moving, growing, base, scale, X };
  box.replaceChildren(svg);
  const said = describe(passes);
  if (handover.textContent !== said) handover.textContent = said;
  move();
}

function move() {
  if (!picture) return;
  const now = serverNow();
  picture.moving.setAttribute("transform", `translate(${-(now - picture.base) * picture.scale})`);
  for (const { a, bar, tail, start, middle } of picture.growing) {
    const end = picture.X(now);
    bar.setAttribute("width", Math.max(4, end - start));
    const lease = picture.X(Math.max(now, a.lease ?? now));
    tail.setAttribute("d", `M${end} ${middle}H${lease}M${lease} ${middle - 4}v8`);
  }
}

function frame() {
  if (!calm.matches && !frozen && !document.hidden) move();
  requestAnimationFrame(frame);
}

// Replaces a part of the page only if it changed, and keeps the keyboard focus.
function show(html) {
  for (const part of document.querySelectorAll("[data-part]")) {
    const fresh = html[part.dataset.part];
    if (part.source === fresh) continue;
    part.source = fresh;
    const focused = part.contains(document.activeElement) ? document.activeElement.id : "";
    part.innerHTML = fresh; // made by our own templates, which escape everything
    if (focused) document.getElementById(focused)?.focus();
  }
}

async function poll() {
  try {
    const answer = await fetch("/board", { signal: AbortSignal.timeout(5000) });
    if (answer.status === 401) return location.assign("/login");
    if (!answer.ok) throw new Error(`HTTP ${answer.status}`);
    const fresh = await answer.json();
    if (paused) return;
    data = fresh;
    clock = data.now - performance.now();
    frozen = 0;
    stale.hidden = true;
    show(data.html);
    build();
  } catch {
    // Do not keep drawing progress that nobody confirmed.
    if (!frozen && data) frozen = performance.now() + clock;
    stale.textContent = "The server does not answer, so this picture is old. Trying again every second.";
    stale.hidden = false;
  }
}

let paused = false;
pause.hidden = false;
pause.addEventListener("click", () => {
  paused = !paused;
  pause.textContent = paused ? "Resume" : "Pause";
  if (paused && data) frozen = performance.now() + clock;
  else poll();
});

const tip = document.createElement("div");
tip.className = "tip";
tip.hidden = true;
document.body.append(tip);
box.addEventListener("pointermove", (event) => {
  const a = event.target.closest(".baton")?.attempt;
  tip.hidden = !a;
  if (!a) return;
  const names = { succeeded: "delivered", failed: "failed", lease_expired: "worker lost", released: "handed back" };
  const seconds = (((a.end ?? serverNow()) - a.start) / 1000).toFixed(1);
  const title = document.createElement("strong");
  title.textContent = a.type ?? `Job ${a.job}`;
  tip.replaceChildren(title, `${a.to ?? ""} ${names[a.outcome] ?? "running"}, ${seconds} s, run ${a.run} of job ${a.job}`);
  tip.style.left = `${Math.min(event.clientX + 14, innerWidth - tip.offsetWidth - 8)}px`;
  tip.style.top = `${event.clientY + 18}px`;
});
box.addEventListener("pointerleave", () => (tip.hidden = true));
box.addEventListener("click", (event) => {
  const a = event.target.closest(".baton")?.attempt;
  if (a?.event) location.assign(`/events/${a.event}`);
});
new ResizeObserver(() => data && build()).observe(box);

(async function loop() {
  if (!paused && !document.hidden) await poll();
  setTimeout(loop, POLL);
})();
requestAnimationFrame(frame);
