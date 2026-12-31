"""The dashboard: a page that shows what the workers are doing right now."""

import asyncio
import dataclasses
import hashlib
import hmac
import json
import re
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import parse_qs, urlsplit

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from fastapi.templating import Jinja2Templates
from psycopg_pool import AsyncConnectionPool

from relayq.api.queries import fetch
from relayq.queue import queue
from relayq.sql import load_queries
from relayq.webhooks import store
from relayq.webhooks.ssrf import UnsafeTarget

HERE = Path(__file__).parent
COOKIE = "relayq_session"
SESSION_SECONDS = 12 * 3600
TRACK_SECONDS = 90  # a little more than the page shows
LATE = 30  # seconds after which waiting jobs are a problem
SLOW = 5  # seconds after which they are worth a mention
FRESH = 0.9  # seconds for which all viewers share one look at the database

ABOUT = (
    "relayq delivers webhooks. An app sends an event once. relayq saves it and keeps trying to"
    " deliver it, for hours if it has to, even if its own workers crash."
)
SOURCE = "https://github.com/abhishektiwari8626-ctrl/relayq"
TEST = "relayq.test"  # the type of the events that the test button sends
TEST_PAYLOAD = json.dumps(
    {"type": TEST, "message": "A test from the relayq dashboard. If you can read this, it arrived."}
).encode()

STATE_NAMES = {
    "ready": "Waiting",
    "running": "In progress",
    "succeeded": "Delivered",
    "dead": "Gave up",
    "cancelled": "Cancelled",
}
OUTCOME_NAMES = {
    None: "Running",
    "succeeded": "Delivered",
    "failed": "Failed",
    "lease_expired": "Worker lost",
    "released": "Handed back",
}
# The product page shows the statements that really run, with the part that matters marked.
SHOWN_SQL = {
    "save": ("relayq.webhooks", "insert_event", "ON CONFLICT (idempotency_key) DO NOTHING"),
    "lease": ("relayq.queue", "claim", "FOR UPDATE SKIP LOCKED"),
    "fence": ("relayq.queue", "complete", "fence = %(fence)s"),
}
HEADERS = {
    # Whatever a template bug lets through, no script runs that is not one of our files.
    "content-security-policy": "default-src 'none'; script-src 'self'; style-src 'self';"
    " font-src 'self'; img-src 'self' data:; connect-src 'self'; form-action 'self';"
    " base-uri 'none'; frame-ancestors 'none'",
    # Not "no-referrer": with that, browsers send "Origin: null" with our own forms.
    "referrer-policy": "same-origin",
    "x-content-type-options": "nosniff",
    "cache-control": "no-store",
}


@dataclasses.dataclass(frozen=True, slots=True)
class Counts:
    ready: int = 0
    running: int = 0
    succeeded: int = 0
    dead: int = 0
    cancelled: int = 0
    oldest_waiting: float = 0  # seconds


def headline(counts: Counts) -> tuple[str, str]:
    """One sentence for the worst thing that is true, and what to do about it."""
    if counts.oldest_waiting > LATE:
        waiting = f"The oldest job has been waiting for {duration(counts.oldest_waiting)}."
        if counts.running == 0:
            return "Nobody is picking up the work", f"{waiting} Check that a worker is running."
        return "The workers cannot keep up", f"{waiting} Start more workers."
    if counts.dead:
        noun = "delivery" if counts.dead == 1 else "deliveries"
        return (
            f"{counts.dead:,} {noun} gave up",
            "They used all their attempts, or the receiver refused for good."
            " Fix the receiver, then replay them.",
        )
    if counts.ready or counts.running:
        advice = ""
        if counts.oldest_waiting >= SLOW:
            waited = duration(counts.oldest_waiting)
            advice = f"Some are waiting for a free worker, the oldest for {waited}."
        return "Every event is delivered or on its way", advice
    if counts.succeeded or counts.cancelled:
        return "Every event has been delivered", ""
    return "No events yet", "Add a receiver and send it a test."


# --- Sessions ----------------------------------------------------------------


def new_session(api_key: str, now: float | None = None) -> str:
    """A cookie value that proves the login without containing the key."""
    expires = str(int((time.time() if now is None else now) + SESSION_SECONDS))
    return f"{expires}.{_seal(api_key, expires)}"


def is_session(api_key: str, value: str) -> bool:
    expires, _, seal = value.partition(".")
    return (
        hmac.compare_digest(seal.encode(), _seal(api_key, expires).encode())
        and int(expires) > time.time()
    )


def _seal(api_key: str, expires: str) -> str:
    return hmac.digest(
        api_key.encode(), f"dashboard session until {expires}".encode(), hashlib.sha256
    ).hex()


# --- Text --------------------------------------------------------------------


def duration(seconds: float) -> str:
    seconds = max(0.0, seconds)
    if seconds < 1:
        return f"{seconds * 1000:.0f} ms"
    if seconds < 10:
        return f"{seconds:.1f} s"
    for size, unit in ((86400, "d"), (3600, "h"), (60, "min")):
        if round(seconds) >= size:
            return f"{seconds / size:.0f} {unit}"
    return f"{seconds:.0f} s"


def ago(moment: datetime) -> str:
    seconds = (datetime.now(UTC) - moment).total_seconds()
    return "just now" if seconds < 1 else f"{duration(round(seconds))} ago"


def explain(job: dict[str, Any], accepted: datetime) -> str:
    """Why a delivery is where it is, and what happens next."""
    state, attempt, most = job["state"], job["attempt"], job["max_attempts"]
    if state == "succeeded":
        took = duration((job["finished_at"] - accepted).total_seconds())
        return f"Delivered on attempt {attempt}, {took} after relayq accepted it."
    if state == "running":
        return f"A worker is sending it now. This is attempt {attempt} of {most}."
    if state == "dead":
        return f"Gave up after attempt {attempt} of {most}."
    if state == "cancelled":
        return "Cancelled before it was delivered."
    wait = (job["run_at"] - datetime.now(UTC)).total_seconds()
    if wait <= -SLOW:
        return "Still waiting for a free worker. Check that one is running."
    if wait <= 0:
        return "Waiting for a free worker."
    if attempt == 0:
        return f"The first attempt is in {duration(wait)}."
    return f"Attempt {attempt} of {most} failed. The next one is in {duration(wait)}."


def verdict(deliveries: list[dict[str, Any]]) -> str:
    """The answer to the question that somebody who sends a test has."""
    states = {d["state"] for d in deliveries}
    if states == {"succeeded"}:
        return "It works"
    if not states or states & {"dead", "cancelled"}:
        return "The test was not delivered"
    if any(d["state"] == "ready" and d["attempt"] for d in deliveries):
        return "Not delivered yet"
    return "Sending your test"


def shown_sql(name: str) -> tuple[str, str, str]:
    """A statement of ours in three pieces: before, in and after the part to mark."""
    package, query, marked = SHOWN_SQL[name]
    return load_queries(package)[query].strip().partition(marked)


def worker_name(name: str) -> str:
    """`host-pid-random` as something to recognise. In a container the pid is always 1."""
    host, _, rest = name.rpartition("-")[0].rpartition("-")
    return host if rest == "1" or not host else f"pid {rest}"


# --- Pages -------------------------------------------------------------------


def dashboard(
    pool: AsyncConnectionPool, api_key: str, *, public: bool, read_body, register
) -> APIRouter:
    router = APIRouter(include_in_schema=False)
    templates = Jinja2Templates(HERE / "templates")
    templates.env.filters |= {"ago": ago, "duration": duration, "worker": worker_name}
    templates.env.globals |= {"STATES": STATE_NAMES, "OUTCOMES": OUTCOME_NAMES, "explain": explain}
    templates.env.globals |= {"ABOUT": ABOUT, "SOURCE": SOURCE, "TEST": TEST}
    templates.env.globals |= {"verdict": verdict}
    board = _Board(pool)

    def signed_in(request: Request) -> bool:
        return is_session(api_key, request.cookies.get(COOKIE, "."))

    def page(request: Request, name: str, status: int = 200, **context: Any) -> HTMLResponse:
        context = {"signed_in": signed_in(request), "public": public} | context
        return templates.TemplateResponse(request, name, context, status, HEADERS)

    def viewer(request: Request) -> bool:
        """Whoever may look. True if they may also see private details."""
        if signed_in(request):
            return True
        if public:
            return False
        raise HTTPException(303, headers={"location": "/login"})

    Private = Annotated[bool, Depends(viewer)]

    def operator(request: Request) -> None:
        """Whoever may change something."""
        # The cookie is SameSite=Strict already. This also stops other sites that share
        # our domain, which browsers count as the same site.
        origin = request.headers.get("origin")
        if origin is not None and urlsplit(origin).netloc != request.headers.get("host"):
            raise HTTPException(403, "this request came from another website")
        if not signed_in(request):
            raise HTTPException(401, "sign in first")

    async def field(request: Request, name: str) -> str:
        form = parse_qs((await read_body(request)).decode(errors="replace"))
        return form.get(name, [""])[0]

    async def parts(private: bool) -> dict[str, Any]:
        data = await board.look()
        context = {
            "counts": data["counts"],
            "headline": headline(data["counts"]),
            "attempts": [_visible(row, private) for row in data["attempts"]],
            "dead": [_visible(row, private) for row in data["dead"]],
            "receivers": [_visible(row, private) for row in data["receivers"]],
            "last_delivery": data["last_delivery"],
            "signed_in": private,
        }
        return {
            "now": data["now"],
            "testable": [row["id"] for row in data["receivers"] if row["enabled"]],
            "track": [_on_track(_visible(row, private)) for row in data["track"]],
            "html": {
                name: templates.get_template(f"_{name}.html").render(context)
                for name in ("summary", "attempts", "receivers", "dead")
            },
        }

    sql = {name: shown_sql(name) for name in SHOWN_SQL}

    @router.get("/")
    async def home(request: Request) -> HTMLResponse:
        """The board for whoever works here, and what relayq is for everybody else."""
        if signed_in(request):
            return await show_board(request, True)
        return page(request, "welcome.html", sql=sql)

    @router.get("/live")
    async def show_board(request: Request, private: Private) -> HTMLResponse:
        return page(request, "board.html", parts=await parts(private))

    @router.get("/board")
    async def board_data(request: Request) -> JSONResponse:
        if not public and not signed_in(request):
            raise HTTPException(401, "sign in first")
        return JSONResponse(await parts(signed_in(request)), headers=HEADERS)

    @router.get("/events")
    async def find_event(private: Private, id: str = "") -> RedirectResponse:
        # Only what can be an id: anything else could redirect to somewhere else.
        wanted = re.sub(r"\W", "", id, flags=re.ASCII) or "unknown"
        return RedirectResponse(f"/events/{wanted}", 303)

    @router.get("/events/{event_id}")
    async def show_event(request: Request, event_id: str, private: Private) -> HTMLResponse:
        event, deliveries = None, []
        if re.fullmatch(r"\w+", event_id, re.ASCII):
            async with pool.connection() as conn:
                if found := await fetch(conn, "event", id=event_id):
                    [event] = found
                    deliveries = await fetch(conn, "deliveries", id=event_id)
                    ids = [d["job_id"] for d in deliveries]
                    attempts = await fetch(conn, "attempts", job_ids=ids)
        if event is None:
            return page(request, "missing.html", 404)
        for delivery in deliveries:
            delivery["attempts"] = [
                _visible(a, private) for a in attempts if a["job_id"] == delivery["job_id"]
            ]
        return page(
            request,
            "event.html",
            event=event,
            payload=event["payload_bytes"].decode() if private else None,
            deliveries=[_visible(d, private) for d in deliveries],
        )

    @router.post("/jobs/{job_id}/replay", dependencies=[Depends(operator)])
    async def replay(request: Request, job_id: int) -> RedirectResponse:
        async with pool.connection() as conn:
            # False means that somebody else was faster, which is fine.
            await queue.replay(conn, job_id)
        board.forget()
        back = await field(request, "event")
        return RedirectResponse(
            f"/events/{back}" if re.fullmatch(r"evt_\w+", back, re.ASCII) else "/#gave-up", 303
        )

    @router.post("/endpoints", dependencies=[Depends(operator)])
    async def add_receiver(request: Request) -> HTMLResponse:
        url = (await field(request, "url")).strip()
        try:
            endpoint = await register(url)
        except UnsafeTarget as e:
            return page(request, "receiver.html", 422, url=url, problem=str(e))
        board.forget()
        return page(request, "receiver.html", 201, endpoint=endpoint)

    @router.post("/endpoints/{endpoint_id}/test", dependencies=[Depends(operator)])
    async def send_test(endpoint_id: int) -> RedirectResponse:
        """A real event, stored, signed and sent like any other, but to one receiver only."""
        async with pool.connection() as conn:
            if not await fetch(conn, "can_receive", id=endpoint_id):
                raise HTTPException(404, "no such receiver, or it is turned off")
            event = await store.create_event(
                conn, type=TEST, payload=TEST_PAYLOAD, only=endpoint_id
            )
        board.forget()
        return RedirectResponse(f"/events/{event.id}", 303)

    @router.get("/login")
    async def login_page(request: Request) -> Response:
        if signed_in(request):
            return RedirectResponse("/", 303)
        return page(request, "login.html", wrong=False)

    @router.post("/login")
    async def login(request: Request) -> Response:
        given = await field(request, "key")
        if not hmac.compare_digest(given.encode(), api_key.encode()):
            return page(request, "login.html", 401, wrong=True)
        answer = RedirectResponse("/", 303)
        answer.set_cookie(
            COOKIE,
            new_session(api_key),
            max_age=SESSION_SECONDS,
            httponly=True,
            samesite="strict",
            secure=request.url.scheme == "https",
        )
        return answer

    @router.post("/logout")
    async def logout() -> RedirectResponse:
        answer = RedirectResponse("/login", 303)
        answer.delete_cookie(COOKIE)
        return answer

    return router


class _Board:
    """One look at the database for everybody who watches at the same moment."""

    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool
        self._lock = asyncio.Lock()
        self._data: dict[str, Any] = {}
        self._until = 0.0

    def forget(self) -> None:
        self._until = 0

    async def look(self) -> dict[str, Any]:
        async with self._lock:
            if time.monotonic() >= self._until:
                self._data = await self._read()
                self._until = time.monotonic() + FRESH
            return self._data

    async def _read(self) -> dict[str, Any]:
        async with self._pool.connection() as conn:
            counts = {row["state"]: row["number"] for row in await fetch(conn, "job_counts")}
            [oldest] = await fetch(conn, "oldest_ready")
            [last] = await fetch(conn, "last_delivery", attempts=200)
            data = {
                "track": await fetch(conn, "track", seconds=TRACK_SECONDS),
                "attempts": await fetch(conn, "recent_attempts", limit=12),
                "dead": await fetch(conn, "dead_jobs", limit=20),
                "receivers": await fetch(conn, "receivers", attempts=200, limit=20),
                "last_delivery": last["at"],
                "counts": Counts(**counts, oldest_waiting=oldest["age"]),
            }
            # Read last, so that nothing on the board is later than "now".
            [now] = await (await conn.execute("SELECT clock_timestamp()")).fetchone()
            return data | {"now": now.timestamp() * 1000}


def _visible(row: dict[str, Any], private: bool) -> dict[str, Any]:
    """The row as this viewer may see it. URLs and answers of receivers can hold secrets."""
    if private:
        return row
    hidden = dict(row)
    if hidden.get("url"):
        hidden["url"] = urlsplit(hidden["url"]).hostname
    for field in ("error", "last_error", "disabled_reason"):
        if hidden.get(field):
            hidden[field] = hidden[field].partition(":")[0]
    return hidden


def _on_track(row: dict[str, Any]) -> dict[str, Any]:
    def ms(moment: datetime | None) -> float | None:
        return moment and moment.timestamp() * 1000

    return {
        "job": row["job_id"],
        "run": row["fence"],
        "worker": row["worker"],
        "name": worker_name(row["worker"]),
        "start": ms(row["started_at"]),
        "end": ms(row["finished_at"]),
        "lease": ms(row["lease_until"]),
        "outcome": row["outcome"],
        "event": row["event_id"],
        "type": row["type"],
        "to": row["url"],
    }
