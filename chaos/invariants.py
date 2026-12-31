"""What must be true once the queue is empty again, however bad the run was.

The checks compare three independent records: the final database, the receiver's own
list, and what the database told each worker at the time.
"""

from collections import Counter
from collections.abc import Set
from dataclasses import dataclass

from psycopg import AsyncConnection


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
    events: Set[str],
    received: Counter[str],
    accepted: Set[tuple[int, int]],
    harmful_jobs: int,
) -> list[Result]:
    """Compare what should have happened with what did.

    `events` are the ids that the sender was given, and `received` is what the receiver took.
    `accepted` holds the (job id, fence) of every completion that a worker was told
    had been accepted.
    """

    async def count(query: str) -> int:
        [number] = await (await conn.execute(query)).fetchone()
        return number

    cur = await conn.execute(
        "SELECT payload->>'event_id' FROM jobs WHERE kind = 'webhook' AND state = 'succeeded'"
    )
    succeeded = {event for (event,) in await cur.fetchall()}
    cur = await conn.execute("SELECT id FROM events")
    stored = {event for (event,) in await cur.fetchall()}
    cur = await conn.execute("SELECT job_id, fence FROM job_attempts WHERE outcome = 'succeeded'")
    rightful = set(await cur.fetchall())
    # Compared with our own list of events, so a job that vanished counts as well.
    return [
        Result("Normal jobs not `succeeded`", len(events - succeeded), 0),
        Result("Normal jobs the receiver never got", len(events - received.keys()), 0),
        # The sender repeats a request when it cannot know whether the commit worked.
        Result("Events stored twice because a request was repeated", len(stored - events), 0),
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
