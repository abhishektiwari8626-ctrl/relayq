"""The HTTP API: register endpoints, send events, look at deliveries."""

import contextlib
import hmac
import json
import re
from collections.abc import AsyncIterator
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.staticfiles import StaticFiles
from psycopg import AsyncConnection, OperationalError
from pydantic import BaseModel, ValidationError

from relayq.api.dashboard import HERE, dashboard
from relayq.api.metrics import metrics
from relayq.api.queries import fetch
from relayq.db import make_pool
from relayq.queue import queue
from relayq.webhooks import store
from relayq.webhooks.ssrf import UnsafeTarget, find_addresses, parse_target

MAX_BODY = 256 * 1024
MAX_ID = 2**63 - 1
EVENT_TYPE = re.compile(r"[A-Za-z0-9_.:/-]{1,128}")

JobId = Annotated[int, Path(ge=1, le=MAX_ID)]


class NewEndpoint(BaseModel):
    url: str


def create_app(
    dsn: str,
    api_key: str,
    *,
    allow_insecure: bool = False,
    public_dashboard: bool = False,
    db_timeout: float = 5,
) -> FastAPI:
    pool = make_pool(dsn, max_size=10, timeout=db_timeout)

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        async with pool:
            yield

    async def require_key(
        given: Annotated[
            HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))
        ],
    ) -> None:
        if given is None or not hmac.compare_digest(given.credentials.encode(), api_key.encode()):
            raise HTTPException(401, "missing or wrong API key", {"www-authenticate": "Bearer"})

    app = FastAPI(title="relayq", lifespan=lifespan)
    v1 = APIRouter(prefix="/v1", dependencies=[Depends(require_key)])

    @app.exception_handler(OperationalError)
    async def database_unavailable(_: Request, error: OperationalError) -> JSONResponse:
        # Whether a commit went through may be unknown here. A client that sent an
        # Idempotency-Key can simply try again.
        return JSONResponse({"detail": "the database is not available"}, 503)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        async with pool.connection() as conn:
            await conn.execute("SELECT 1")
        return {"status": "ok"}

    @app.get("/metrics")
    async def show_metrics() -> Response:
        async with pool.connection() as conn:
            return Response(await metrics(conn), media_type="text/plain; version=0.0.4")

    async def register(url: str) -> store.Endpoint:
        """Raises UnsafeTarget if webhooks may not be sent there."""
        target = parse_target(url, allow_insecure=allow_insecure)
        await find_addresses(target, allow_insecure=allow_insecure)
        async with pool.connection() as conn:
            return await store.create_endpoint(conn, url)

    # The routes read their body themselves. FastAPI would read all of it, whatever its
    # size, before it even looks at the key.
    #
    # In every route below, leaving the `async with` block or returning from
    # create_event means the commit is done. Only then is the response built.

    @v1.post("/endpoints", status_code=201)
    async def register_endpoint(request: Request) -> store.Endpoint:
        """Register a URL. This is the only response that contains the secret."""
        try:
            new = NewEndpoint.model_validate_json(await _read_body(request))
        except ValidationError:
            raise HTTPException(
                422, 'the body must be JSON such as {"url": "https://..."}'
            ) from None
        try:
            return await register(new.url)
        except UnsafeTarget as e:
            raise HTTPException(422, str(e)) from e

    @v1.post("/events", status_code=202)
    async def send_event(
        request: Request,
        idempotency_key: Annotated[str | None, Header(min_length=1, max_length=255)] = None,
    ) -> store.Event:
        """Accept an event. The body is delivered to every endpoint exactly as it was sent."""
        body = await _read_body(request)
        event_type = _event_type(body)
        async with pool.connection() as conn:
            try:
                return await store.create_event(
                    conn, type=event_type, payload=body, idempotency_key=idempotency_key
                )
            except store.IdempotencyConflict:
                raise HTTPException(
                    409, "this Idempotency-Key was already used with a different body"
                ) from None

    @v1.get("/events/{event_id}")
    async def show_event(event_id: str) -> dict[str, Any]:
        if not re.fullmatch(r"evt_\w+", event_id, re.ASCII):
            raise HTTPException(404, "no such event")
        async with pool.connection() as conn:
            events = await fetch(conn, "event", id=event_id)
            if not events:
                raise HTTPException(404, "no such event")
            deliveries = await fetch(conn, "deliveries", id=event_id)
            attempts = await fetch(conn, "attempts", job_ids=[d["job_id"] for d in deliveries])
        [event] = events
        for delivery in deliveries:
            delivery["attempts"] = [
                {k: v for k, v in attempt.items() if k != "job_id"}
                for attempt in attempts
                if attempt["job_id"] == delivery["job_id"]
            ]
        payload = json.loads(event.pop("payload_bytes"))
        return event | {"payload": payload, "deliveries": deliveries}

    @v1.get("/jobs")
    async def list_jobs(
        state: Literal["ready", "running", "succeeded", "dead", "cancelled"],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        cursor: Annotated[int, Query(ge=1, le=MAX_ID)] = MAX_ID,
    ) -> dict[str, Any]:
        """Newest first. Pass `next_cursor` as `cursor` to get the next page."""
        async with pool.connection() as conn:
            # One more than asked for, to find out whether there is another page.
            jobs = await fetch(conn, "jobs", state=state, before=cursor, limit=limit + 1)
        page = jobs[:limit]
        return {"jobs": page, "next_cursor": page[-1]["id"] if len(jobs) > limit else None}

    @v1.post("/jobs/{job_id}/replay")
    async def replay(job_id: JobId) -> dict[str, Any]:
        async with pool.connection() as conn:
            if not await queue.replay(conn, job_id):
                await _explain_refusal(conn, job_id, "only dead jobs can be replayed")
        return {"id": job_id, "state": "ready"}

    @v1.post("/jobs/{job_id}/cancel")
    async def cancel(job_id: JobId) -> dict[str, Any]:
        async with pool.connection() as conn:
            if not await queue.cancel(conn, job_id):
                await _explain_refusal(conn, job_id, "only waiting jobs can be cancelled")
        return {"id": job_id, "state": "cancelled"}

    app.include_router(v1)
    app.include_router(
        dashboard(pool, api_key, public=public_dashboard, read_body=_read_body, register=register)
    )
    app.mount("/static", StaticFiles(directory=HERE / "static"))
    return app


async def _explain_refusal(conn: AsyncConnection, job_id: int, reason: str) -> None:
    if await fetch(conn, "job_exists", id=job_id):
        raise HTTPException(409, reason)
    raise HTTPException(404, "no such job")


async def _read_body(request: Request) -> bytes:
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY:
            raise HTTPException(413, f"the body is larger than {MAX_BODY} bytes")
    return bytes(body)


def _event_type(body: bytes) -> str:
    try:
        event = json.loads(body.decode("utf-8"), parse_constant=_refuse_constant)
    except (ValueError, RecursionError):
        raise HTTPException(422, "the body must be JSON in UTF-8") from None
    event_type = event.get("type") if isinstance(event, dict) else None
    if not isinstance(event_type, str) or not EVENT_TYPE.fullmatch(event_type):
        raise HTTPException(422, 'the body must be an object with a "type" such as "order.paid"')
    return event_type


def _refuse_constant(name: str) -> None:
    raise ValueError(f"{name} is not JSON")  # Python would accept NaN and Infinity
