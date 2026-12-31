"""One worker process of the chaos test. Started, frozen and killed by chaos/run.py."""

import logging
import os
import random

import httpx

from relayq.queue import worker

client = httpx.AsyncClient(timeout=15)


async def deliver(job):
    """What the real webhook handler will do, without the signing."""
    answer = await client.post(
        os.environ["RECEIVER_URL"],
        headers={"webhook-id": job.payload["webhook_id"]},
        json=job.payload,
    )
    answer.raise_for_status()


async def always_fails(job):
    raise RuntimeError("this job never works")


async def kills_worker(job):
    os._exit(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    worker.run(
        os.environ["DATABASE_URL"],
        {"deliver": deliver, "always_fails": always_fails, "kills_worker": kills_worker},
        worker.Settings.from_env(os.environ),
        # The real delays grow to hours. This test is about crashes, not patience.
        retry_delay=lambda attempt: random.uniform(0.1, 1),
    )
