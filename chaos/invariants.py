"""What must be true once the queue is empty again, however bad the run was.

The checks compare three independent records: the final database, the receiver's own
list, and what the database told each worker at the time.
"""

from collections import Counter
from collections.abc import Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import datetime

from psycopg import AsyncConnection


@dataclass(frozen=True, slots=True)
class Pause:
    endpoint_id: int
    begin: datetime
    end: datetime


@dataclass(frozen=True, slots=True)
class Result:
    name: str
    found: int
    wanted: int

    @property
    def ok(self) -> bool:
        return self.found == self.wanted


async def check(
    conn: AsyncConnection,
    *,
    events: Mapping[str, int],
    received: Mapping[int, Counter[str]],
    pauses: Sequence[Pause],
    accepted: Set[tuple[int, int]],
    harmful_jobs: int,
) -> list[Result]:
    """Compare what should have happened with what did.

    `events` are the ids that the sender was given, each with the endpoint that has to get
    it, and `received` is what the receiver behind each endpoint took.
    `accepted` holds the (job id, fence) of every completion that a worker was told
    had been accepted.
    """

    async def count(query: str, *params: object) -> int:
        [number] = await (await conn.execute(query, params or None)).fetchone()
        return number

    cur = await conn.execute(
        "SELECT payload->>'event_id' FROM jobs WHERE kind = 'webhook' AND state = 'succeeded'"
    )
    succeeded = {event for (event,) in await cur.fetchall()}
    cur = await conn.execute("SELECT id FROM events")
    stored = {event for (event,) in await cur.fetchall()}
    cur = await conn.execute("SELECT job_id, fence FROM job_attempts WHERE outcome = 'succeeded'")
    rightful = set(await cur.fetchall())
    during_pauses = sum(
        [
            await count(
                "SELECT count(*) FROM job_attempts a JOIN jobs j ON j.id = a.job_id"
                " WHERE j.lane = %s AND a.started_at > %s AND a.started_at < %s",
                str(pause.endpoint_id),
                pause.begin,
                pause.end,
            )
            for pause in pauses
        ]
    )
    # Compared with our own list of events, so a job that vanished counts as well.
    return [
        Result("Normal jobs not `succeeded`", len(events.keys() - succeeded), 0),
        Result(
            "Normal jobs the receiver never got",
            sum(event not in received[endpoint] for event, endpoint in events.items()),
            0,
        ),
        # Each receiver belongs to one customer and asked for one type of event.
        Result(
            "Webhooks that reached the wrong receiver",
            sum(events.get(event) != id for id, taken in received.items() for event in taken),
            0,
        ),
        Result("Deliveries started while their receiver was paused", during_pauses, 0),
        # The sender repeats a request when it cannot know whether the commit worked.
        Result(
            "Events stored twice because a request was repeated", len(stored - events.keys()), 0
        ),
        Result(
            "Jobs with more than one accepted completion",
            await count(
                "SELECT count(*) FROM (SELECT FROM job_attempts WHERE outcome = 'succeeded'"
                " GROUP BY job_id HAVING count(*) > 1) AS twice"
            ),
            0,
        ),
        Result(
            "Jobs `succeeded` without an accepted completion",
            await count(
                "SELECT count(*) FROM jobs j WHERE state = 'succeeded' AND NOT EXISTS"
                " (SELECT FROM job_attempts a WHERE a.job_id = j.id AND outcome = 'succeeded')"
            ),
            0,
        ),
        # A wrongly accepted zombie leaves a job that looks perfect, credited to the new
        # owner. Only the zombie's own record of the answer gives it away.
        Result("Completions accepted without holding the lease", len(accepted - rightful), 0),
        Result(
            "Attempts left without an outcome",
            await count("SELECT count(*) FROM job_attempts WHERE outcome IS NULL"),
            0,
        ),
        Result(
            "Harmful jobs that are `dead`",
            await count("SELECT count(*) FROM jobs WHERE kind <> 'webhook' AND state = 'dead'"),
            harmful_jobs,
        ),
    ]
