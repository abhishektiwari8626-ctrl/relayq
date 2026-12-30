"""A real worker process with test handlers. Started by the tests, never by users.

It prints one line per handler event so that a test can wait for the event
itself instead of guessing how long it takes.
"""

import asyncio
import logging
import os

from relayq.queue import worker


def say(event, job):
    print(f"{event} {job.id}", flush=True)


async def sleep(job):
    say("started", job)
    try:
        await asyncio.sleep(job.payload["seconds"])
    except asyncio.CancelledError:
        say("cancelled", job)
        raise
    say("finished", job)


async def kill_the_process(job):
    say("started", job)
    os._exit(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    worker.run(
        os.environ["DATABASE_URL"],
        {"sleep": sleep, "kill": kill_the_process},
        worker.Settings.from_env(os.environ),
    )
