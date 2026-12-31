"""The dashboard: a page that shows what the workers are doing right now."""

import asyncio
import dataclasses
import hashlib
import hmac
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

HERE = Path(__file__).parent
COOKIE = "relayq_session"
SESSION_SECONDS = 12 * 3600
TRACK_SECONDS = 90  # a little more than the page shows
LATE = 30  # seconds after which waiting jobs are a problem
FRESH = 0.9  # seconds for which all viewers share one look at the database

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
        return "Every event is delivered or on its way", ""
    if counts.succeeded or counts.cancelled:
        return "Every event has been delivered", ""
    return "No events yet", "Register an endpoint and send the first one through the API."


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


def explain(job: dict[str, Any]) -> str:
    """Why a delivery is where it is, and what happens next."""
    state, attempt, most = job["state"], job["attempt"], job["max_attempts"]
    if state == "succeeded":
        return f"Delivered on attempt {attempt}."
    if state == "running":
        return f"A worker is sending it now. This is attempt {attempt} of {most}."
    if state == "dead":
        return f"Gave up after attempt {attempt} of {most}."
    if state == "cancelled":
        return "Cancelled before it was delivered."
    wait = (job["run_at"] - datetime.now(UTC)).total_seconds()
    if wait <= 0:
        return "Waiting for a free worker."
    if attempt == 0:
        return f"The first attempt is in {duration(wait)}."
    return f"Attempt {attempt} of {most} failed. The next one is in {duration(wait)}."


def worker_name(name: str) -> str:
    """`host-pid-random` as something to recognise. In a container the pid is always 1."""
    host, _, rest = name.rpartition("-")[0].rpartition("-")
    return host if rest == "1" or not host else f"pid {rest}"


# --- Pages -------------------------------------------------------------------


def dashboard(pool: AsyncConnectionPool, api_key: str, *, public: bool, read_body) -> APIRouter:
    router = APIRouter(include_in_schema=False)
    templates = Jinja2Templates(HERE / "templates")
    templates.env.filters |= {"ago": ago, "duration": duration, "worker": worker_name}
    templates.env.globals |= {"STATES": STATE_NAMES, "OUTCOMES": OUTCOME_NAMES, "explain": explain}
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

    async def parts(private: bool) -> dict[str, Any]:
        data = await board.look()
        context = {
            "counts": data["counts"],
            "headline": headline(data["counts"]),
            "attempts": [_visible(row, private) for row in data["attempts"]],
            "dead": [_visible(row, private) for row in data["dead"]],
            "signed_in": private,
        }
        return {
            "now": data["now"],
            "track": [_on_track(_visible(row, private)) for row in data["track"]],
            "html": {
                name: templates.get_template(f"_{name}.html").render(context)
                for name in ("summary", "attempts", "dead")
            },
        }

    @router.get("/")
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
        back = parse_qs((await read_body(request)).decode(errors="replace")).get("event", [""])[0]
        return RedirectResponse(
            f"/events/{back}" if re.fullmatch(r"evt_\w+", back, re.ASCII) else "/#gave-up", 303
        )

    @router.get("/login")
    async def login_page(request: Request) -> Response:
        if signed_in(request):
            return RedirectResponse("/", 303)
        return page(request, "login.html", wrong=False)

    @router.post("/login")
    async def login(request: Request) -> Response:
        form = parse_qs((await read_body(request)).decode(errors="replace"))
        given = form.get("key", [""])[0]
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
            data = {
                "track": await fetch(conn, "track", seconds=TRACK_SECONDS),
                "attempts": await fetch(conn, "recent_attempts", limit=12),
                "dead": await fetch(conn, "dead_jobs", limit=20),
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
    for field in ("error", "last_error"):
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
