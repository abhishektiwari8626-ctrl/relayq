"""What must be true once the queue is empty again, however bad the run was.

The checks read the final database and the receiver's own list. They do not trust
anything a worker says about itself.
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
    conn: AsyncConnection, *, events: Set[str], received: Counter[str], harmful_jobs: int
) -> list[Result]:
    """`events` are the ids of all normal jobs, `received` what the receiver accepted."""

    async def count(query: str) -> int:
        [number] = await (await conn.execute(query)).fetchone()
        return number

    cur = await conn.execute(
        "SELECT dedupe_key FROM jobs WHERE kind = 'deliver' AND state = 'succeeded'"
    )
    succeeded = {key for (key,) in await cur.fetchall()}
    # Compared with our own list of events, so a job that vanished counts as well.
    return [
        Result("Normal jobs not `succeeded`", len(events - succeeded), 0),
        Result("Normal jobs the receiver never got", len(events - received.keys()), 0),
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
        Result(
            "Attempts left without an outcome",
            await count("SELECT count(*) FROM job_attempts WHERE outcome IS NULL"),
            0,
        ),
        Result(
            "Harmful jobs that are `dead`",
            await count("SELECT count(*) FROM jobs WHERE kind <> 'deliver' AND state = 'dead'"),
            harmful_jobs,
        ),
    ]
