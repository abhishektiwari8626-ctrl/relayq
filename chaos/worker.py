"""One worker process of the chaos test. Started, frozen and killed by chaos/run.py."""

import asyncio
import logging
import os
import random

from relayq.db import make_pool
from relayq.queue import queue
from relayq.queue.worker import Settings, Worker, serve
from relayq.webhooks.deliver import KIND, Deliverer, http_client


async def always_fails(job):
    raise RuntimeError("this job never works")


async def kills_worker(job):
    os._exit(1)


async def complete_and_log(conn, job_id, fence, complete=queue.complete):
    """The real complete(), plus a line that chaos/run.py checks afterwards."""
    accepted = await complete(conn, job_id, fence)
    if accepted:
        print(f"accepted {job_id} {fence}", flush=True)
    return accepted


async def main():
    dsn = os.environ["DATABASE_URL"]
    async with make_pool(dsn, max_size=5) as pool, http_client() as client:
        handlers = {
            KIND: Deliverer(pool, client, allow_insecure=True),  # the receiver is on localhost
            "always_fails": always_fails,
            "kills_worker": kills_worker,
        }
        # The real delays grow to hours. This test is about crashes, not patience.
        await serve(
            Worker(
                dsn,
                handlers,
                Settings.from_env(os.environ),
                retry_delay=lambda attempt: random.uniform(0.1, 1),
            )
        )


if __name__ == "__main__":
    queue.complete = complete_and_log
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    # psycopg's async mode does not support Windows' default event loop.
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(main())
