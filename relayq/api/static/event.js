// Follows an event until all its deliveries have ended, so that nobody has to reload.

const main = document.getElementById("event");
const said = document.getElementById("said");
const calm = matchMedia("(prefers-reduced-motion: reduce)");
const news = (page) => [...page.querySelectorAll("h1, .next")].map((e) => e.textContent).join(". ");

async function look() {
  if (!document.hidden) {
    try {
      const answer = await fetch(location.href, { signal: AbortSignal.timeout(5000) });
      if (answer.ok) {
        const page = new DOMParser().parseFromString(await answer.text(), "text/html");
        const fresh = page.getElementById("event");
        if (!fresh) return location.reload(); // signed out
        const before = news(main);
        const replace = () => {
          if (main.innerHTML !== fresh.innerHTML) main.innerHTML = fresh.innerHTML; // our own template
        };
        // The browser moves the baton from its old place to its new one, where it can.
        if (news(fresh) !== before && document.startViewTransition && !calm.matches) {
          const change = document.startViewTransition(replace);
          change.ready.catch(() => {}); // skipped, for example in a hidden tab
          await change.updateCallbackDone;
        } else replace();
        if (news(main) !== before) said.textContent = news(main);
        main.toggleAttribute("data-unfinished", fresh.hasAttribute("data-unfinished"));
      }
    } catch {
      // The server does not answer. The page keeps what is known, and asks again.
    }
  }
  follow();
}

function follow() {
  if (main.hasAttribute("data-unfinished")) setTimeout(look, 700);
}
follow();
