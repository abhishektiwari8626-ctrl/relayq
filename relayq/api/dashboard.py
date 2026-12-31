"""The dashboard: a page that shows what the workers are doing right now."""

import asyncio
import dataclasses
import json
import re
import time
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import parse_qs, urlsplit

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from fastapi.templating import Jinja2Templates
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from relayq.api.auth import (
    OPERATOR,
    SESSION_SECONDS,
    Caller,
    caller_by_key,
    caller_by_session,
    key_mark,
    new_session,
)
from relayq.api.queries import fetch, without_workers
from relayq.queue import queue
from relayq.sql import load_queries
from relayq.webhooks import store
from relayq.webhooks.housekeeping import FAILED
from relayq.webhooks.ssrf import UnsafeTarget

HERE = Path(__file__).parent
COOKIE = "relayq_session"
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
    "save": (
        "relayq.webhooks",
        "insert_event",
        "ON CONFLICT (customer_id, idempotency_key) DO NOTHING",
    ),
    "lease": ("relayq.queue", "reap", "lease_until <= clock_timestamp()"),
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
    unserved: float = 0  # the same, without receivers that a worker is busy with


def headline(counts: Counts, operator: bool = True) -> tuple[str, str]:
    """One sentence for the worst thing that is true, and what to do about it."""
    late = max(counts.unserved, 0 if counts.running else counts.oldest_waiting)
    if late > LATE:
        waiting = f"The oldest has been waiting for {duration(late)}."
        if not operator:
            return "Your deliveries are late", f"{waiting} Nothing is lost, they will be sent."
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
    if counts.oldest_waiting > LATE:
        return (
            "A receiver answers too slowly",
            f"Its deliveries wait in line, the oldest for {duration(counts.oldest_waiting)}."
            " Other receivers do not have to wait for it.",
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
    if seconds < 60:
        return "just now" if seconds < 1 else f"{seconds:.0f} s ago"
    return f"{duration(seconds)} ago"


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
    if job.get("paused"):
        return "On hold, because this receiver is paused. It is sent when you resume it."
    wait = (job["run_at"] - datetime.now(UTC)).total_seconds()
    if wait <= -SLOW and job.get("busy"):
        return "Waiting in line. This receiver is still busy with earlier deliveries."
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
    pool: AsyncConnectionPool, api_key: str, *, public: bool, read_body, register, change
) -> APIRouter:
    router = APIRouter(include_in_schema=False)
    templates = Jinja2Templates(HERE / "templates")
    templates.env.filters |= {"ago": ago, "duration": duration, "worker": worker_name}
    templates.env.globals |= {"STATES": STATE_NAMES, "OUTCOMES": OUTCOME_NAMES, "explain": explain}
    templates.env.globals |= {"ABOUT": ABOUT, "SOURCE": SOURCE, "TEST": TEST}
    templates.env.globals |= {"verdict": verdict, "DEFAULT": store.DEFAULT, "FAILED": FAILED}
    boards = _Boards(pool)

    async def caller(request: Request) -> Caller | None:
        """Who is signed in. The operator may look at one customer with ?customer=..."""
        found = await caller_by_session(pool, api_key, request.cookies.get(COOKIE, ""))
        wanted = request.query_params.get("customer")
        if found == OPERATOR and wanted:
            async with pool.connection() as conn:
                if not store.CUSTOMER_ID.fullmatch(wanted) or not await store.customer_exists(
                    conn, wanted
                ):
                    raise HTTPException(404, "no such customer")
            return Caller(wanted, operator=True)
        return found

    Someone = Annotated[Caller | None, Depends(caller)]

    def page(
        request: Request, who: Caller | None, template: str, status: int = 200, /, **context: Any
    ) -> HTMLResponse:
        context |= {"signed_in": bool(who and who.signed_in), "public": public}
        context |= {"operator": bool(who and who.operator), "scope": who and who.customer}
        return templates.TemplateResponse(request, template, context, status, HEADERS)

    def viewer(found: Someone) -> Caller:
        """Whoever may look. Strangers only ever see what belongs to the default customer."""
        if found:
            return found
        if public:
            return Caller(store.DEFAULT, signed_in=False)
        raise HTTPException(303, headers={"location": "/login"})

    Viewer = Annotated[Caller, Depends(viewer)]

    def editor(request: Request, found: Someone) -> Caller:
        """Whoever may change something. What they may change, `customer` decides."""
        # The cookie is SameSite=Strict already. This also stops other sites that share
        # our domain, which browsers count as the same site.
        origin = request.headers.get("origin")
        if origin is not None and urlsplit(origin).netloc != request.headers.get("host"):
            raise HTTPException(403, "this request came from another website")
        if not found:
            raise HTTPException(401, "sign in first")
        return found

    Editor = Annotated[Caller, Depends(editor)]

    def operator(found: Editor) -> Caller:
        if not found.operator:
            raise HTTPException(403, "only whoever runs relayq may do this")
        return found

    def operator_page(found: Viewer) -> Caller:
        if not found.operator:
            raise HTTPException(404)
        return found

    async def fields(request: Request) -> dict[str, str]:
        form = parse_qs((await read_body(request)).decode(errors="replace"))
        return {name: values[0].strip() for name, values in form.items()}

    async def parts(who: Caller) -> dict[str, Any]:
        data = await boards.look(who.customer)
        shown = partial(_visible, who=who)
        context = {
            "counts": data["counts"],
            "headline": headline(data["counts"], who.operator or not who.signed_in),
            "attempts": [shown(row) for row in data["attempts"]],
            "dead": [shown(row) for row in data["dead"]],
            "receivers": [shown(row) for row in data["receivers"]],
            "last_delivery": data["last_delivery"],
            "signed_in": who.signed_in,
            # With several customers on one board, each receiver says whose it is.
            "whose": who.customer is None and data["customers"] > 1,
        }
        return {
            "now": data["now"],
            "testable": [r["id"] for r in data["receivers"] if r["enabled"] and not r["paused"]],
            # Customers do not see our workers.
            "track": [_on_track(shown(row)) for row in data["track"]] if _sees_workers(who) else [],
            "html": {
                name: templates.get_template(f"_{name}.html").render(context)
                for name in ("summary", "attempts", "receivers", "dead")
            },
        }

    async def customers(who: Caller) -> list[dict[str, Any]]:
        """To choose from, if there is a choice."""
        if not who.operator:
            return []
        async with pool.connection() as conn:
            return await store.list_customers(conn)

    sql = {name: shown_sql(name) for name in SHOWN_SQL}

    @router.get("/")
    async def home(request: Request, found: Someone) -> HTMLResponse:
        """The board for whoever works here, and what relayq is for everybody else."""
        if found:
            return await show_board(request, found)
        return page(request, None, "welcome.html", sql=sql)

    @router.get("/live")
    async def show_board(request: Request, who: Viewer) -> HTMLResponse:
        return page(
            request,
            who,
            "board.html",
            parts=await parts(who),
            customers=await customers(who),
            workers=_sees_workers(who),
        )

    @router.get("/board")
    async def board_data(found: Someone) -> JSONResponse:
        if not public and not found:
            raise HTTPException(401, "sign in first")
        who = found or Caller(store.DEFAULT, signed_in=False)
        return JSONResponse(await parts(who), headers=HEADERS)

    @router.get("/events")
    async def find_event(who: Viewer, id: str = "") -> RedirectResponse:
        # Only what can be an id: anything else could redirect to somewhere else.
        wanted = re.sub(r"\W", "", id, flags=re.ASCII) or "unknown"
        return RedirectResponse(f"/events/{wanted}", 303)

    @router.get("/events/{event_id}")
    async def show_event(request: Request, event_id: str, who: Viewer) -> HTMLResponse:
        event, deliveries = None, []
        if re.fullmatch(r"\w+", event_id, re.ASCII):
            async with pool.connection() as conn:
                if found := await fetch(conn, "event", id=event_id, customer=who.customer):
                    [event] = found
                    deliveries = await fetch(conn, "deliveries", id=event_id)
                    ids = [d["job_id"] for d in deliveries]
                    attempts = await fetch(conn, "attempts", job_ids=ids)
        if event is None:
            return page(request, who, "missing.html", 404)
        for delivery in deliveries:
            delivery["attempts"] = [
                _visible(a, who) for a in attempts if a["job_id"] == delivery["job_id"]
            ]
        return page(
            request,
            who,
            "event.html",
            event=event,
            payload=event["payload_bytes"].decode() if who.signed_in else None,
            deliveries=[_visible(d, who) for d in deliveries],
        )

    @router.post("/jobs/{job_id}/replay")
    async def replay(request: Request, job_id: int, who: Editor) -> RedirectResponse:
        async with pool.connection() as conn:
            job = await fetch(conn, "job_owner", id=min(job_id, store.MAX_ID))
            if not job or job[0]["deleted"] or who.customer not in (None, job[0]["customer"]):
                raise HTTPException(404, "no such delivery, or its receiver was deleted")
            # False means that somebody else was faster, which is fine.
            await queue.replay(conn, job_id)
        boards.forget()
        back = (await fields(request)).get("event", "")
        return RedirectResponse(
            f"/events/{back}" if re.fullmatch(r"evt_\w+", back, re.ASCII) else "/#gave-up", 303
        )

    # --- Receivers -----------------------------------------------------------

    @router.post("/endpoints")
    async def add_receiver(request: Request, who: Editor) -> HTMLResponse:
        form = await fields(request)
        customer = (form.get("customer") if who.operator else None) or who.owner
        try:
            endpoint = await register(form.get("url", ""), customer, _types(form))
        except (UnsafeTarget, ValueError, store.NoSuchCustomer) as e:
            return page(
                request,
                who,
                "receiver_added.html",
                422,
                form=form | {"customer": customer},
                problem=_problem(e),
                bad_types=isinstance(e, ValueError),
                customers=await customers(who),
            )
        boards.forget()
        return page(request, who, "receiver_added.html", 201, endpoint=endpoint)

    @router.get("/receivers/{endpoint_id}")
    async def show_receiver(request: Request, endpoint_id: int, who: Viewer) -> HTMLResponse:
        if not who.signed_in:
            raise HTTPException(303, headers={"location": "/login"})
        return await receiver_page(request, endpoint_id, who)

    async def receiver_page(
        request: Request,
        endpoint_id: int,
        who: Caller,
        status: int = 200,
        form: dict[str, str] | None = None,
        error: Exception | None = None,
    ) -> HTMLResponse:
        receiver = await find_receiver(endpoint_id, who)
        if receiver is None:
            raise HTTPException(404, "no such receiver")
        async with pool.connection() as conn:
            ids = await fetch(
                conn,
                "customer_dead_ids",
                customer=receiver["customer"],
                id=endpoint_id,
                limit=10,
            )
            dead = await fetch(conn, "dead_jobs", ids=[row["id"] for row in ids])
        return page(
            request,
            who,
            "receiver.html",
            status,
            r=receiver,
            dead=[_visible(row, who) for row in dead],
            counts=Counts(dead=receiver["gave_up"]),
            form=form
            or {
                "url": receiver["url"],
                "event_types": ", ".join(receiver["event_types"] or ()),
            },
            problem=error and _problem(error),
            bad_types=isinstance(error, ValueError),
        )

    async def find_receiver(endpoint_id: int, who: Caller) -> dict[str, Any] | None:
        if not 0 < endpoint_id <= store.MAX_ID:
            return None
        async with pool.connection() as conn:
            latest = await _latest(conn, who.customer, 200)
            found = await fetch(
                conn, "receivers", customer=who.customer, id=endpoint_id, limit=1, **latest
            )
        return _visible(found[0], who) if found else None

    def done(endpoint_id: int) -> RedirectResponse:
        boards.forget()
        return RedirectResponse(f"/receivers/{endpoint_id}", 303)

    @router.post("/endpoints/{endpoint_id}/test")
    async def send_test(endpoint_id: int, who: Editor) -> RedirectResponse:
        """A real event, stored, signed and sent like any other, but to one receiver only."""
        receiver = await find_receiver(endpoint_id, who)
        if receiver is None or not receiver["enabled"]:
            raise HTTPException(404, "no such receiver, or it is turned off")
        async with pool.connection() as conn:
            event = await store.create_event(
                conn,
                type=TEST,
                payload=TEST_PAYLOAD,
                customer=receiver["customer"],
                only=endpoint_id,
            )
        boards.forget()
        return RedirectResponse(f"/events/{event.id}", 303)

    @router.post("/endpoints/{endpoint_id}/change")
    async def change_receiver(request: Request, endpoint_id: int, who: Editor) -> Response:
        if await find_receiver(endpoint_id, who) is None:
            raise HTTPException(404, "no such receiver")
        form = await fields(request)
        try:
            await change(
                endpoint_id, who.customer, url=form.get("url", ""), event_types=_types(form)
            )
        except (UnsafeTarget, ValueError) as e:
            return await receiver_page(request, endpoint_id, who, 422, form, e)
        return done(endpoint_id)

    @router.post("/endpoints/{endpoint_id}/{action}")
    async def act(endpoint_id: int, action: str, who: Editor) -> RedirectResponse:
        if action not in ("pause", "resume", "replay", "delete") or not (
            await find_receiver(endpoint_id, who)
        ):
            raise HTTPException(404, "no such receiver")
        async with pool.connection() as conn:
            if action == "delete":
                await store.delete_endpoint(conn, endpoint_id, who.customer)
                boards.forget()
                return RedirectResponse("/#receivers", 303)
            if action == "replay":
                await store.replay_endpoint(conn, endpoint_id, who.customer)
            else:
                status = "paused" if action == "pause" else "active"
                await store.change_endpoint(conn, endpoint_id, who.customer, status=status)
        return done(endpoint_id)

    # --- Customers -----------------------------------------------------------

    @router.get("/customers")
    async def show_customers(
        request: Request, who: Annotated[Caller, Depends(operator_page)]
    ) -> HTMLResponse:
        return page(request, who, "customers.html", customers=await customers(who))

    @router.post("/customers")
    async def add_customer(
        request: Request, who: Annotated[Caller, Depends(operator)]
    ) -> HTMLResponse:
        form = await fields(request)
        id, name = form.get("id", ""), form.get("name", "")
        key = problem = None
        if not store.CUSTOMER_ID.fullmatch(id):
            problem = "Use small letters, digits, - and _ for the id, for example acme-inc"
        elif not 0 < len(name) <= 200 or not name.isprintable():
            problem = "Give the customer a name of up to 200 characters"
        else:
            async with pool.connection() as conn:
                key = await store.create_customer(conn, id, name)
            if key is None:
                problem = "This id is taken, or belonged to a customer who was deleted"
        if problem:
            known = await customers(who)
            return page(
                request, who, "customers.html", 422, customers=known, form=form, problem=problem
            )
        return page(request, who, "customer_key.html", 201, id=id, name=name, key=key, new=True)

    @router.post("/customers/{customer_id}/key")
    async def change_key(
        request: Request, customer_id: str, who: Annotated[Caller, Depends(operator)]
    ) -> HTMLResponse:
        async with pool.connection() as conn:
            key = await store.change_customer_key(conn, customer_id)
        if key is None:
            raise HTTPException(404, "no such customer with a key")
        return page(
            request, who, "customer_key.html", id=customer_id, name=customer_id, key=key, new=False
        )

    @router.post("/customers/{customer_id}/delete")
    async def remove_customer(
        customer_id: str, who: Annotated[Caller, Depends(operator)]
    ) -> RedirectResponse:
        async with pool.connection() as conn:
            if not await store.delete_customer(conn, customer_id):
                raise HTTPException(404, "no such customer, or it cannot be deleted")
        boards.forget()
        return RedirectResponse("/customers", 303)

    # --- Signing in ----------------------------------------------------------

    @router.get("/login")
    async def login_page(request: Request, found: Someone) -> Response:
        if found:
            return RedirectResponse("/", 303)
        return page(request, None, "login.html", wrong=False)

    @router.post("/login")
    async def login(request: Request) -> Response:
        found = await caller_by_key(pool, api_key, (await fields(request)).get("key", ""))
        mark = ""
        if found and found.customer:
            async with pool.connection() as conn:
                mark = await key_mark(conn, found.customer)
        if not found or (found.customer and not mark):
            return page(request, None, "login.html", 401, wrong=True)
        answer = RedirectResponse("/", 303)
        answer.set_cookie(
            COOKIE,
            new_session(api_key, customer=found.customer or "", mark=mark),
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


def _types(form: dict[str, str]) -> list[str] | None:
    """What was typed, separated by commas or spaces. Nothing means all events."""
    return re.split(r"[\s,]+", form["event_types"].strip(", ")) if form.get("event_types") else None


def _problem(error: Exception) -> str:
    return "there is no such customer" if isinstance(error, store.NoSuchCustomer) else str(error)


async def _latest(conn: AsyncConnection, customer: str | None, limit: int) -> dict[str, list[int]]:
    """The latest attempts, as the statements want them."""
    if customer is None:
        found = await fetch(conn, "latest", limit=limit)
    else:
        found = await fetch(conn, "customer_latest", customer=customer, limit=limit)
    return {"jobs": [a["job_id"] for a in found], "fences": [a["fence"] for a in found]}


class _Boards:
    """For each customer, one look at the database for all who watch at the same moment."""

    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool
        self._boards: dict[str | None, _Board] = {}

    def forget(self) -> None:
        self._boards.clear()

    async def look(self, customer: str | None) -> dict[str, Any]:
        if len(self._boards) > 1000:
            self._boards.clear()
        board = self._boards.setdefault(customer, _Board(self._pool, customer))
        return await board.look()


class _Board:
    def __init__(self, pool: AsyncConnectionPool, customer: str | None) -> None:
        self._pool = pool
        self._customer = customer
        self._lock = asyncio.Lock()
        self._data: dict[str, Any] = {}
        self._until = 0.0

    async def look(self) -> dict[str, Any]:
        async with self._lock:
            if time.monotonic() >= self._until:
                self._data = await self._read()
                self._until = time.monotonic() + FRESH
            return self._data

    async def _read(self) -> dict[str, Any]:
        customer = self._customer
        async with self._pool.connection() as conn:
            if customer is None:
                states = await fetch(conn, "job_counts")
                dead = await fetch(conn, "dead_ids", limit=20)
                customers = len(await store.list_customers(conn))
            else:
                states = await fetch(conn, "customer_job_counts", customer=customer)
                dead = await fetch(conn, "customer_dead_ids", customer=customer, id=None, limit=20)
                customers = 1
            counts = {row["state"]: row["number"] for row in states}
            [oldest] = await fetch(conn, "oldest_ready", customer=customer)
            latest = await _latest(conn, customer, 200)
            [last] = await fetch(conn, "last_delivery", **latest)
            data = {
                "track": await fetch(conn, "track", seconds=TRACK_SECONDS, customer=customer),
                "attempts": await fetch(conn, "recent_attempts", limit=12, **latest),
                "dead": await fetch(conn, "dead_jobs", ids=[row["id"] for row in dead]),
                "receivers": await fetch(
                    conn, "receivers", customer=customer, id=None, limit=20, **latest
                ),
                "last_delivery": last["at"],
                "customers": customers,
                "counts": Counts(
                    **counts, oldest_waiting=oldest["age"], unserved=oldest["unserved"]
                ),
            }
            # Read last, so that nothing on the board is later than "now".
            [now] = await (await conn.execute("SELECT clock_timestamp()")).fetchone()
            return data | {"now": now.timestamp() * 1000}


def _sees_workers(who: Caller) -> bool:
    """Strangers do as well, if the board is public: that is what a public board is for."""
    return who.operator or not who.signed_in


def _visible(row: dict[str, Any], who: Caller) -> dict[str, Any]:
    """The row as this viewer may see it. URLs and answers of receivers can hold secrets."""
    if who.operator:
        return row
    if who.signed_in:
        return without_workers(row)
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
