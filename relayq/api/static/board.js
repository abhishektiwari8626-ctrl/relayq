// Keeps the board up to date.

import { Track } from "/static/track.js";

const POLL = 1_000;

const box = document.getElementById("track");
const handover = document.getElementById("handover");
const stale = document.getElementById("stale");
const freeze = document.getElementById("freeze");
const calm = matchMedia("(prefers-reduced-motion: reduce)");
const EASE = "cubic-bezier(0.2, 0.8, 0.2, 1)";

let data = null;
let clock = 0; // server time minus performance.now()
let frozen = 0; // server time at which the picture stopped, or 0
const serverNow = () => frozen || performance.now() + clock;
const track = box && new Track(box, { now: serverNow }); // customers do not see the workers

function build() {
  if (!track) return;
  const said = track.draw(data.track);
  if (handover.textContent !== said) handover.textContent = said;
}

function frame() {
  if (!calm.matches && !frozen && !document.hidden) track?.move();
  requestAnimationFrame(frame);
}

// What to compare between the old and the new content of a part: key -> text.
const keyed = (part) => new Map([...part.querySelectorAll("[data-key]")].map((e) => [e.dataset.key, e.textContent]));

// Points at what is new. The text itself is there at once, for everybody.
function highlight(part, before) {
  if (calm.matches || !before.size) return;
  for (const node of part.querySelectorAll("[data-key]")) {
    const old = before.get(node.dataset.key);
    if (old === node.textContent) continue;
    const value = node.matches("h1") ? node : node.querySelector("dd");
    if (value) {
      value.animate([{ transform: "translateY(0.2em)", opacity: 0.6 }, {}], { duration: 260, easing: EASE });
    } else if (old === undefined) {
      node.animate([{ transform: "translateY(-0.6rem)", opacity: 0 }, {}], { duration: 260, easing: EASE });
    } else {
      node.classList.add("changed");
    }
  }
}

// Replaces a part of the page only if it changed, and keeps the keyboard focus.
function show(html) {
  for (const part of document.querySelectorAll("[data-part]")) {
    const fresh = html[part.dataset.part];
    if (part.source === fresh) continue;
    part.source = fresh;
    const focused = part.contains(document.activeElement) ? document.activeElement.id : "";
    const before = keyed(part);
    part.innerHTML = fresh; // made by our own templates, which escape everything
    if (focused) document.getElementById(focused)?.focus();
    highlight(part, before);
  }
}

async function poll() {
  try {
    const answer = await fetch(`/board${location.search}`, { signal: AbortSignal.timeout(5000) });
    if (answer.status === 401) return location.assign("/login");
    if (!answer.ok) throw new Error(`HTTP ${answer.status}`);
    const fresh = await answer.json();
    if (still) return;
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

// Only the picture. Pausing deliveries is something else, on the page of a receiver.
let still = false;
freeze.hidden = false;
freeze.addEventListener("click", () => {
  still = !still;
  freeze.textContent = still ? "Unfreeze" : "Freeze";
  if (still && data) frozen = performance.now() + clock;
  else poll();
});

if (box) {
  const tip = document.createElement("div");
  tip.className = "tip";
  tip.hidden = true;
  document.body.append(tip);
  box.addEventListener("pointermove", (event) => {
    const a = Track.attemptAt(event);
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
    const a = Track.attemptAt(event);
    if (a?.event) location.assign(`/events/${a.event}`);
  });
  new ResizeObserver(() => data && build()).observe(box);
}

(async function loop() {
  if (!still && !document.hidden) await poll();
  setTimeout(loop, POLL);
})();
requestAnimationFrame(frame);
