// The product page: visitors crash workers of a simulation that follows relayq's rules. It is
// shown twice, as dots and on the same track that the dashboard uses.

import { Field } from "/static/field.js";
import { Track, count } from "/static/track.js";

const LEASE = 3_000;
const RENEW = 1_000;
const RESTART = 7_000;
const SLOTS = 4; // jobs that one worker does at a time
const TYPES = ["order.paid", "order.shipped", "invoice.created", "user.signed_up", "refund.issued"];

const between = (low, high) => low + Math.random() * (high - low);

class Relay {
  time = 0;
  next = 0;
  jobs = 0;
  queue = [];
  attempts = [];
  known = []; // the newest jobs, whatever became of them
  lease = LEASE;
  watcher = null; // is told when something moves
  workers = [1, 2, 3].map((n) => ({ id: `w${n}`, name: `Worker ${n}`, deadUntil: 0 }));
  sent = 0;
  delivered = 0;
  twice = 0;

  get running() {
    return this.attempts.filter((a) => !a.outcome);
  }
  get waiting() {
    return this.queue.length;
  }
  // Counted, not assumed: what was sent, minus everything that can be found somewhere.
  get lost() {
    return this.sent - this.delivered - this.queue.length - this.running.length;
  }
  isDead(worker) {
    return worker.deadUntil > this.time;
  }
  held(worker) {
    return this.running.filter((a) => a.worker === worker.id);
  }

  crash(worker) {
    worker.deadUntil = this.time + RESTART;
    for (const a of this.held(worker)) {
      // The request was already out, so the receiver may have it although nobody noted that.
      if (this.time > a.start + (a.until - a.start) * 0.6) this.arrive(a);
    }
    this.watcher?.crashed(worker.id);
  }

  arrive(a) {
    this.watcher?.sent(a.worker, `r${1 + (a.job % 3)}`, a.job_.reached);
    a.job_.reached = true;
  }

  become(job, state) {
    job.state = state;
    job.changed = this.time;
  }

  step(ms) {
    this.time += ms;
    if (this.time >= this.next && this.queue.length < 60) {
      this.next = this.time + between(150, 620);
      this.sent++;
      const job = { id: ++this.jobs, run: 0, at: this.time, type: TYPES[this.jobs % TYPES.length], reached: false };
      this.become(job, "waiting");
      this.queue.push(job);
      this.known.push(job);
      if (this.known.length > 3_000) this.known.splice(0, 1_000);
    }
    for (const a of this.running) {
      const worker = this.workers.find((w) => w.id === a.worker);
      if (this.isDead(worker) || a.abandoned) {
        a.abandoned = true; // a restarted worker does not know about it
        if (this.time >= a.lease) this.end(a, "lease_expired", 0);
      } else if (this.time >= a.until) {
        if (Math.random() < 0.07) this.end(a, "failed", 1_500);
        else this.end(a, "succeeded");
      } else if (this.time >= a.renewed + RENEW) {
        a.renewed = this.time;
        a.lease = this.time + LEASE;
      }
    }
    const alive = this.workers.filter((w) => !this.isDead(w));
    for (const job of this.queue.filter((j) => j.at <= this.time)) {
      const free = alive.filter((w) => this.held(w).length < SLOTS);
      if (!free.length) break;
      const worker = free.reduce((a, b) => (this.held(a).length <= this.held(b).length ? a : b));
      const taken = this.held(worker).map((a) => a.slot);
      this.queue.splice(this.queue.indexOf(job), 1);
      this.become(job, "running");
      this.watcher?.took(worker.id);
      this.attempts.push({
        job: job.id, run: ++job.run, job_: job, type: job.type, worker: worker.id, name: worker.name,
        slot: [0, 1, 2, 3].find((n) => !taken.includes(n)),
        start: this.time, until: this.time + between(700, 3_400), renewed: this.time,
        lease: this.time + LEASE, end: null, outcome: null,
      });
    }
    if (this.attempts.length > 300) this.attempts = this.attempts.slice(-200);
  }

  end(a, outcome, retryIn) {
    a.outcome = outcome;
    a.end = this.time;
    a.lease = null;
    if (outcome === "succeeded") {
      this.delivered++;
      if (a.job_.reached) this.twice++;
      this.arrive(a);
      this.become(a.job_, "delivered");
    } else {
      this.queue.push(Object.assign(a.job_, { at: this.time + retryIn }));
      this.become(a.job_, "waiting");
    }
  }
}

// --- The stage -------------------------------------------------------------

const box = document.getElementById("track");
const story = document.getElementById("handover");
const any = document.getElementById("crash");
const calm = matchMedia("(prefers-reduced-motion: reduce)");
const relay = new Relay();
const field = new Field(document.getElementById("room"), relay);
relay.watcher = field;
for (let i = 0; i < 7_000; i++) relay.step(50); // so that the picture does not begin empty

const small = box.clientWidth < 640;
const track = new Track(box, {
  now: () => relay.time, past: small ? 9_000 : 18_000, ticks: small ? [8, 6, 4, 2] : [15, 10, 5],
  future: LEASE * 1.15, bar: 13, step: 17, lane: 84,
});
let touched = false;
let said = "";

const buttons = relay.workers.map((worker) => {
  const button = document.createElement("button");
  button.className = "crash";
  button.type = "button";
  button.addEventListener("click", () => crash(worker));
  document.querySelector(`[data-worker="${worker.id.slice(1)}"] .cap`).append(button);
  return button;
});
function crash(worker) {
  touched = true;
  if (relay.isDead(worker)) return;
  relay.crash(worker);
  update();
}
any.addEventListener("click", () => {
  const alive = relay.workers.filter((w) => !relay.isDead(w));
  if (alive.length) crash(alive.reduce((a, b) => (relay.held(a).length >= relay.held(b).length ? a : b)));
});

function tell(moved) {
  const dead = relay.workers.filter((w) => relay.isDead(w));
  if (dead.length === 3) {
    return "All three workers are down. New events wait in the database until one is back.";
  }
  const holding = dead.find((w) => relay.held(w).length);
  if (holding) {
    return `${holding.name} crashed while it held ${count(relay.held(holding).length, "job")}. Nobody touches them until their leases run out.`;
  }
  if (dead.length && !moved) {
    return `${dead[0].name} crashed, but it held no jobs. The others carry on.`;
  }
  return moved || "Three workers are delivering. Crash one while it is busy.";
}

const numbers = Object.fromEntries([...document.querySelectorAll("[data-count]")].map((n) => [n.dataset.count, n]));
function set(name, value) {
  const node = numbers[name];
  const text = value.toLocaleString("en");
  if (node.textContent === text) return;
  node.textContent = text;
  if (!calm.matches) {
    node.animate([{ transform: "translateY(0.12em)" }, {}], { duration: 200, easing: "ease-out" });
  }
}

function update() {
  const down = new Set(relay.workers.filter((w) => relay.isDead(w)).map((w) => w.id));
  const text = tell(track.draw(relay.attempts, down));
  if (text !== said) story.textContent = said = text;
  relay.workers.forEach((w, i) => {
    buttons[i].closest(".box").classList.toggle("down", down.has(w.id));
    const dead = down.has(w.id);
    const label = dead ? "Restarting" : "Crash";
    // Not `disabled`: that would take the keyboard focus away from whoever pressed it.
    buttons[i].setAttribute("aria-disabled", dead);
    if (buttons[i].textContent !== label) {
      buttons[i].textContent = label;
      buttons[i].setAttribute("aria-label", dead ? `${w.name} is restarting` : `Crash ${w.name}`);
    }
  });
  any.setAttribute("aria-disabled", down.size === 3);
  set("sent", relay.sent);
  set("delivered", relay.delivered);
  set("open", relay.waiting + relay.running.length);
  set("twice", relay.twice);
  set("lost", relay.lost);
}

const visible = new Set([field.room]);
const eyes = new IntersectionObserver((entries) => {
  for (const { isIntersecting, target } of entries) visible[isIntersecting ? "add" : "delete"](target);
});
eyes.observe(field.room);
eyes.observe(box);
new ResizeObserver(() => update()).observe(box);
new ResizeObserver(() => {
  field.measure();
  field.draw();
}).observe(field.room);

let last = performance.now();
let drawn = 0;
let shown = 0; // simulated time that somebody could see
requestAnimationFrame(function frame(now) {
  const passed = Math.min(now - last, 100); // after a pause it goes on where it stopped
  last = now;
  if (visible.size) {
    relay.step(passed);
    shown += passed;
    // Whoever only looks should see it happen too, once.
    if (!touched && shown > 5_000) any.click();
    if (now - drawn > (calm.matches ? 1_000 : 120)) {
      drawn = now;
      update();
      if (calm.matches) field.draw();
    } else if (!calm.matches) {
      track.move();
    }
    if (!calm.matches && visible.has(field.room)) field.draw();
  }
  requestAnimationFrame(frame);
});

// --- One dot for each event of the chaos test ------------------------------

const dots = document.getElementById("dots");
const [ALL, TWICE] = [Number(dots.dataset.all), Number(dots.dataset.twice)];

function paint(part) {
  const width = dots.clientWidth;
  const pitch = width < 640 ? 3 : 5; // whole pixels, or the dots shimmer
  const gap = width < 640 ? 1 : 1.5;
  const columns = Math.floor(width / pitch);
  const rows = Math.ceil(ALL / columns);
  const density = Math.min(devicePixelRatio || 1, 2);
  dots.width = width * density;
  dots.height = rows * pitch * density;
  const pen = dots.getContext("2d");
  pen.scale(density, density);
  const style = getComputedStyle(dots);
  const [once, twice] = ["--lit", "--twice"].map((name) => style.getPropertyValue(name));
  for (let i = 0; i < ALL * part; i++) {
    pen.fillStyle = i < ALL - TWICE ? once : twice;
    pen.fillRect((i % columns) * pitch, Math.floor(i / columns) * pitch, pitch - gap, pitch - gap);
  }
}

let painted = calm.matches ? 1 : 0;
new ResizeObserver(() => paint(painted)).observe(dots.parentElement);
if (!painted) {
  new IntersectionObserver(([entry], observer) => {
    if (!entry.isIntersecting) return;
    observer.disconnect();
    const start = performance.now();
    requestAnimationFrame(function grow(now) {
      const t = Math.min(1, Math.max(0, (now - start) / 1_600));
      painted = 1 - (1 - t) ** 3;
      paint(painted);
      if (t < 1) requestAnimationFrame(grow);
    });
  }, { threshold: 0.2 }).observe(dots);
}

// --- One rule at a time ----------------------------------------------------

const rules = document.getElementById("rules");
const items = [...rules.children];
function open(chosen) {
  for (const item of items) {
    item.toggleAttribute("data-open", item === chosen);
    item.querySelector("h3 button").setAttribute("aria-expanded", item === chosen);
  }
}
for (const item of items) {
  const title = item.querySelector("h3");
  const button = document.createElement("button");
  button.type = "button";
  button.append(...title.childNodes);
  title.append(button);
  item.firstElementChild.addEventListener("click", () => open(item));
}
rules.classList.add("tabs");
open(items[0]);

// --- Copying the commands --------------------------------------------------

const copy = document.getElementById("copy");
if (navigator.clipboard) {
  copy.hidden = false;
  copy.addEventListener("click", async () => {
    await navigator.clipboard.writeText(document.getElementById("commands").textContent.trim());
    copy.textContent = "Copied";
    setTimeout(() => (copy.textContent = "Copy"), 1_600);
  });
}
