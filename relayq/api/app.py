"""The HTTP API: customers, their endpoints and events, and what became of each delivery."""

import contextlib
import json
import re
from collections.abc import AsyncIterator, Iterator
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.staticfiles import StaticFiles
from psycopg import AsyncConnection, OperationalError
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from relayq.api.auth import Caller, caller_by_key
from relayq.api.dashboard import HERE, dashboard
from relayq.api.metrics import metrics
from relayq.api.queries import fetch, without_workers
from relayq.db import make_pool
from relayq.queue import queue
from relayq.webhooks import store
from relayq.webhooks.ssrf import UnsafeTarget, find_addresses, parse_target

MAX_BODY = 256 * 1024
MAX_ID = 2**63 - 1
EVENT_TYPE = re.compile(r"[A-Za-z0-9_.:/-]{1,128}")

RESERVED = "relayq."  # types that only relayq itself may send
MAX_EVENT_TYPES = 100

Id = Annotated[int, Path(ge=1, le=MAX_ID)]
CustomerId = Annotated[str, Path(max_length=63)]
EventTypes = Annotated[list[str], Field(min_length=1, max_length=MAX_EVENT_TYPES)]


class Body(BaseModel):
    model_config = ConfigDict(extra="forbid")  # a misspelt field must not be ignored


class NewCustomer(Body):
    id: Annotated[str, Field(pattern=f"^{store.CUSTOMER_ID.pattern}$")]
    name: Annotated[str, Field(min_length=1, max_length=200, pattern=r"^[^\x00-\x1f]+$")]


class NewEndpoint(Body):
    url: str
    event_types: EventTypes | None = None


class EndpointChange(Body):
    url: str = ""
    event_types: EventTypes | None = None
    status: Literal["active", "paused"] = "active"


class BadEventType(ValueError):
    pass


def check_event_types(types: list[str] | None) -> list[str] | None:
    """Without duplicates. Each is a type, or the beginning of types such as "order.*"."""
    for type in types or ():
        if not EVENT_TYPE.fullmatch(type.removesuffix(".*")):
            raise BadEventType(f"{type!r} is not an event type such as order.paid or order.*")
    return None if types is None else list(dict.fromkeys(types))


def create_app(
    dsn: str,
    api_key: str,
    *,
    allow_insecure: bool = False,
    public_dashboard: bool = False,
    public_metrics: bool = True,
    db_timeout: float = 5,
) -> FastAPI:
    pool = make_pool(dsn, max_size=10, timeout=db_timeout)

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        async with pool:
            yield

    async def who(
        request: Request,
        given: Annotated[
            HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))
        ],
        relayq_customer: Annotated[str | None, Header()] = None,
    ) -> Caller:
        """Whose key it is. The operator may act for one customer by naming it in a header."""
        caller = given and await caller_by_key(pool, api_key, given.credentials)
        if not caller:
            raise HTTPException(401, "missing or wrong API key", {"www-authenticate": "Bearer"})
        if relayq_customer is None or relayq_customer == caller.customer:
            return caller
        if not caller.operator:
            raise HTTPException(403, "this key belongs to another customer")
        await customer_must_exist(relayq_customer)
        return Caller(relayq_customer, operator=True)

    async def customer_must_exist(id: str) -> None:
        async with pool.connection() as conn:
            if not store.CUSTOMER_ID.fullmatch(id) or not await store.customer_exists(conn, id):
                raise HTTPException(404, "no such customer")

    async def operator(caller: Annotated[Caller, Depends(who)]) -> None:
        if not caller.operator:
            raise HTTPException(403, "only the key of whoever runs relayq may do this")

    Who = Annotated[Caller, Depends(who)]

    app = FastAPI(title="relayq", lifespan=lifespan)
    v1 = APIRouter(prefix="/v1", dependencies=[Depends(who)])
    customers = APIRouter(prefix="/customers", dependencies=[Depends(operator)])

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

    @app.get("/metrics", dependencies=[] if public_metrics else [Depends(operator)])
    async def show_metrics() -> Response:
        async with pool.connection() as conn:
            return Response(await metrics(conn), media_type="text/plain; version=0.0.4")

    async def check_url(url: str) -> None:
        """Raises UnsafeTarget if webhooks may not be sent there."""
        target = parse_target(url, allow_insecure=allow_insecure)
        await find_addresses(target, allow_insecure=allow_insecure)

    async def register(url: str, customer: str, event_types: list[str] | None) -> store.NewEndpoint:
        """Raises UnsafeTarget, BadEventType or NoSuchCustomer."""
        event_types = check_event_types(event_types)
        await check_url(url)
        async with pool.connection() as conn:
            return await store.create_endpoint(
                conn, url, customer=customer, event_types=event_types
            )

    async def change(id: int, customer: str | None, **changes: Any) -> store.Endpoint | None:
        """Raises UnsafeTarget or BadEventType."""
        if "event_types" in changes:
            changes["event_types"] = check_event_types(changes["event_types"])
        if "url" in changes:
            await check_url(changes["url"])
        async with pool.connection() as conn:
            return await store.change_endpoint(conn, id, customer, **changes)

    # The routes read their body themselves. FastAPI would read all of it, whatever its
    # size, before it even looks at the key.
    #
    # In every route below, leaving the `async with` block or returning from
    # create_event means the commit is done. Only then is the response built.

    @customers.post("", status_code=201)
    async def add_customer(request: Request) -> dict[str, str]:
        """The only response that contains the customer's API key."""
        new = await _read_model(
            request, NewCustomer, '{"id": "acme", "name": "Acme Inc."}, with a short lower-case id'
        )
        async with pool.connection() as conn:
            key = await store.create_customer(conn, new.id, new.name)
        if key is None:
            raise HTTPException(409, "this id is taken, or belonged to a deleted customer")
        return {"id": new.id, "name": new.name, "api_key": key}

    @customers.get("")
    async def show_customers() -> dict[str, Any]:
        async with pool.connection() as conn:
            return {"customers": await store.list_customers(conn)}

    @customers.post("/{customer_id}/key")
    async def change_key(customer_id: CustomerId) -> dict[str, str]:
        """A new key. The old one stops working at once."""
        async with pool.connection() as conn:
            key = await store.change_customer_key(conn, customer_id)
        if key is None:
            raise HTTPException(404, "no such customer with a key")
        return {"id": customer_id, "api_key": key}

    @customers.delete("/{customer_id}", status_code=204)
    async def remove_customer(customer_id: CustomerId) -> None:
        """Takes the key away, deletes the endpoints and cancels what is waiting."""
        async with pool.connection() as conn:
            if not await store.delete_customer(conn, customer_id):
                raise HTTPException(404, "no such customer, or it cannot be deleted")

    @v1.post("/endpoints", status_code=201)
    async def register_endpoint(request: Request, caller: Who) -> store.NewEndpoint:
        """Register a URL. This is the only response that contains the secret."""
        new = await _read_model(
            request, NewEndpoint, '{"url": "https://...", "event_types": ["order.*"]}'
        )
        with _explained():
            return await register(new.url, caller.owner, new.event_types)

    @v1.get("/endpoints")
    async def show_endpoints(
        caller: Who,
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        cursor: Annotated[int, Query(ge=1, le=MAX_ID)] = MAX_ID,
    ) -> dict[str, Any]:
        """Newest first. Pass `next_cursor` as `cursor` to get the next page."""
        async with pool.connection() as conn:
            found = await store.list_endpoints(
                conn, caller.customer, before=cursor, limit=limit + 1
            )
        page = found[:limit]
        return {"endpoints": page, "next_cursor": page[-1].id if len(found) > limit else None}

    @v1.get("/endpoints/{endpoint_id}")
    async def show_endpoint(endpoint_id: Id, caller: Who) -> store.Endpoint:
        async with pool.connection() as conn:
            return _found(await store.get_endpoint(conn, endpoint_id, caller.customer))

    @v1.patch("/endpoints/{endpoint_id}")
    async def change_endpoint(endpoint_id: Id, request: Request, caller: Who) -> store.Endpoint:
        """Change the URL or the event types, or pause it and start it again."""
        new = await _read_model(
            request, EndpointChange, '{"status": "paused"}, {"event_types": null} or {"url": "..."}'
        )
        with _explained():
            changes = new.model_dump(exclude_unset=True)
            return _found(await change(endpoint_id, caller.customer, **changes))

    @v1.delete("/endpoints/{endpoint_id}", status_code=204)
    async def remove_endpoint(endpoint_id: Id, caller: Who) -> None:
        """Nothing is sent there any more. Waiting deliveries are cancelled."""
        async with pool.connection() as conn:
            if not await store.delete_endpoint(conn, endpoint_id, caller.customer):
                raise HTTPException(404, "no such endpoint")

    @v1.post("/endpoints/{endpoint_id}/replay")
    async def replay_endpoint(endpoint_id: Id, caller: Who) -> dict[str, int]:
        """Try every delivery to this endpoint again that gave up."""
        async with pool.connection() as conn:
            number = await store.replay_endpoint(conn, endpoint_id, caller.customer)
        if number is None:
            raise HTTPException(404, "no such endpoint")
        return {"id": endpoint_id, "replayed": number}

    @v1.post("/events", status_code=202)
    async def send_event(
        request: Request,
        caller: Who,
        idempotency_key: Annotated[str | None, Header(min_length=1, max_length=255)] = None,
    ) -> store.Event:
        """Accept an event. The body goes to each endpoint of the customer that wants its type,
        exactly as it was sent."""
        body = await _read_body(request)
        event_type = _event_type(body)
        async with pool.connection() as conn:
            try:
                return await store.create_event(
                    conn,
                    type=event_type,
                    payload=body,
                    customer=caller.owner,
                    idempotency_key=idempotency_key,
                )
            except store.IdempotencyConflict:
                raise HTTPException(
                    409, "this Idempotency-Key was already used with a different body"
                ) from None

    @v1.get("/events/{event_id}")
    async def show_event(event_id: str, caller: Who) -> dict[str, Any]:
        if not re.fullmatch(r"evt_\w+", event_id, re.ASCII):
            raise HTTPException(404, "no such event")
        async with pool.connection() as conn:
            events = await fetch(conn, "event", id=event_id, customer=caller.customer)
            if not events:
                raise HTTPException(404, "no such event")
            deliveries = await fetch(conn, "deliveries", id=event_id)
            attempts = await fetch(conn, "attempts", job_ids=[d["job_id"] for d in deliveries])
        [event] = events
        shown = dict if caller.operator else without_workers
        deliveries = [shown(delivery) for delivery in deliveries]
        for delivery in deliveries:
            delivery["attempts"] = [
                {k: v for k, v in attempt.items() if k != "job_id"}
                for attempt in map(shown, attempts)
                if attempt["job_id"] == delivery["job_id"]
            ]
        payload = json.loads(event.pop("payload_bytes"))
        return event | {"payload": payload, "deliveries": deliveries}

    @v1.get("/jobs")
    async def list_jobs(
        caller: Who,
        state: Literal["ready", "running", "succeeded", "dead", "cancelled"],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        cursor: Annotated[int, Query(ge=1, le=MAX_ID)] = MAX_ID,
    ) -> dict[str, Any]:
        """Newest first. Pass `next_cursor` as `cursor` to get the next page."""
        async with pool.connection() as conn:
            # One more than asked for, to find out whether there is another page.
            wanted = {"state": state, "before": cursor, "limit": limit + 1}
            if caller.customer is None:
                jobs = await fetch(conn, "jobs", **wanted)
            else:
                jobs = await fetch(conn, "customer_jobs", customer=caller.customer, **wanted)
        page = jobs[:limit] if caller.operator else [without_workers(j) for j in jobs[:limit]]
        return {"jobs": page, "next_cursor": page[-1]["id"] if len(jobs) > limit else None}

    @v1.post("/jobs/{job_id}/replay")
    async def replay(job_id: Id, caller: Who) -> dict[str, Any]:
        async with pool.connection() as conn:
            if (await _owned_job(conn, job_id, caller))["deleted"]:
                raise HTTPException(409, "the endpoint of this job was deleted")
            if not await queue.replay(conn, job_id):
                raise HTTPException(409, "only dead jobs can be replayed")
        return {"id": job_id, "state": "ready"}

    @v1.post("/jobs/{job_id}/cancel")
    async def cancel(job_id: Id, caller: Who) -> dict[str, Any]:
        async with pool.connection() as conn:
            await _owned_job(conn, job_id, caller)
            if not await queue.cancel(conn, job_id):
                raise HTTPException(409, "only waiting jobs can be cancelled")
        return {"id": job_id, "state": "cancelled"}

    v1.include_router(customers)
    app.include_router(v1)
    app.include_router(
        dashboard(
            pool,
            api_key,
            public=public_dashboard,
            read_body=_read_body,
            register=register,
            change=change,
        )
    )
    app.mount("/static", StaticFiles(directory=HERE / "static"))
    return app


async def _owned_job(conn: AsyncConnection, job_id: int, caller: Caller) -> dict[str, Any]:
    found = await fetch(conn, "job_owner", id=job_id)
    if not found or caller.customer not in (None, found[0]["customer"]):
        raise HTTPException(404, "no such job")
    return found[0]


def _found(endpoint: store.Endpoint | None) -> store.Endpoint:
    if endpoint is None:
        raise HTTPException(404, "no such endpoint")
    return endpoint


@contextlib.contextmanager
def _explained() -> Iterator[None]:
    try:
        yield
    except (UnsafeTarget, BadEventType) as e:
        raise HTTPException(422, str(e)) from e
    except store.NoSuchCustomer:
        raise HTTPException(404, "no such customer") from None


async def _read_model[Model: Body](request: Request, model: type[Model], example: str) -> Model:
    try:
        return model.model_validate_json(await _read_body(request))
    except ValidationError:
        raise HTTPException(422, f"the body must be JSON such as {example}") from None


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
    if event_type.startswith(RESERVED):
        raise HTTPException(422, f'types that start with "{RESERVED}" are sent by relayq itself')
    return event_type


def _refuse_constant(name: str) -> None:
    raise ValueError(f"{name} is not JSON")  # Python would accept NaN and Infinity
