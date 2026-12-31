"""Everything at once, to look at: python -m chaos.demo

Starts the API, some workers, a receiver that is slow and sometimes refuses, and a
steady stream of events. Then kill a worker by hand and watch the dashboard.
"""

import argparse
import asyncio
import os
import random
import secrets
import subprocess
import sys

import httpx
import psutil
import psycopg
from psycopg.conninfo import make_conninfo

from chaos.receiver import Receiver
from chaos.run import WINDOWS
from relayq.cli import migrate

RESTART = 20  # seconds, long enough to watch the other workers take over first
EVENTS = ("order.paid", "order.shipped", "invoice.created", "user.signed_up", "refund.issued")
DEFAULT_DSN = "postgresql://relayq@127.0.0.1:54329/relayq"
DATABASE = "relayq_demo"
KILL = "taskkill /F /PID" if WINDOWS else "kill -9"


def start(*arguments: str, env: dict[str, str], quiet: bool) -> subprocess.Popen:
    out = subprocess.DEVNULL if quiet else None
    return subprocess.Popen(
        [sys.executable, "-m", "relayq.cli", *arguments], env=env, stdout=out, stderr=out
    )


def real_pid(process: subprocess.Popen) -> int:
    """On Windows a virtual environment starts Python through a launcher."""
    children = psutil.Process(process.pid).children()
    return children[0].pid if WINDOWS and children else process.pid


def fresh_database(server: str) -> str:
    """The demo never touches your own data, and starts without the last demo's receivers."""
    with psycopg.connect(server, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DATABASE}")
    dsn = make_conninfo(server, dbname=DATABASE)
    migrate(dsn)
    return dsn


async def send_events(client: httpx.AsyncClient, per_second: float) -> None:
    number = 0
    while True:
        number += 1
        event = {"type": random.choice(EVENTS), "number": number}
        # Without an answer nobody knows whether the event was saved. The key makes
        # sending it again safe.
        key = {"idempotency-key": secrets.token_hex(8)}
        while True:
            try:
                (await client.post("/v1/events", json=event, headers=key)).raise_for_status()
                break
            except httpx.HTTPError:
                await asyncio.sleep(0.5)
        await asyncio.sleep(random.expovariate(per_second))


async def replace_dead(workers: list[subprocess.Popen], start_worker) -> None:
    """What Docker or systemd does on a server: a worker that died is started again."""
    while True:
        await asyncio.sleep(1)
        for i, worker in enumerate(workers):
            if worker.poll() is not None:
                await asyncio.sleep(RESTART)
                workers[i] = start_worker()
                await asyncio.sleep(1)
                print(f"  A new worker replaced it:  {KILL} {real_pid(workers[i])}", flush=True)


async def demo(args: argparse.Namespace) -> None:
    key = os.environ.get("API_KEY") or secrets.token_urlsafe(16)
    env = os.environ | {
        "DATABASE_URL": args.dsn,
        "API_KEY": key,
        "ALLOW_INSECURE_TARGETS": "true",  # the receiver runs on this machine
        "LEASE_SECONDS": str(args.lease),
        "CONCURRENCY": "6",
    }
    url = f"http://127.0.0.1:{args.port}"
    processes = [start("api", "--port", str(args.port), env=env, quiet=True)]
    workers = []

    def start_worker() -> subprocess.Popen:
        return start("worker", env=env, quiet=True)

    try:
        async with (
            Receiver(random.Random(), failure_rate=0.08, delay=answer_time) as receiver,
            httpx.AsyncClient(
                base_url=url, headers={"authorization": f"Bearer {key}"}, trust_env=False
            ) as client,
        ):
            while True:
                try:
                    (await client.get("/healthz")).raise_for_status()
                    break
                except httpx.HTTPError:
                    if processes[0].poll() is not None:
                        sys.exit(f"The API could not start. Is port {args.port} in use?")
                    await asyncio.sleep(0.2)
            await client.post("/v1/endpoints", json={"url": f"{receiver.url}hooks"})
            workers += [start_worker() for _ in range(args.workers)]
            await asyncio.sleep(1)
            print(f"\n  Dashboard  {url}\n  API key    {key}")
            print('\n  1. Open the dashboard, sign in with the key and press "Send a test".')
            print("  2. Kill a worker and watch its jobs move:")
            for worker in workers:
                print(f"    {KILL} {real_pid(worker)}")
            print("\n  Ctrl+C stops everything.\n", flush=True)
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(replace_dead(workers, start_worker))
                tasks.create_task(send_events(client, args.rate))
    finally:
        for process in processes + workers:
            for child in psutil.Process(process.pid).children() if process.poll() is None else []:
                child.kill()
            process.kill()


def answer_time(rng: random.Random) -> float:
    return rng.uniform(0.4, 5)


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m chaos.demo", description=__doc__)
    parser.add_argument(
        "--dsn",
        default=os.environ.get("DATABASE_URL", DEFAULT_DSN),
        help=f"the server on which to create the database {DATABASE}",
    )
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--rate", type=float, default=2.5, help="events per second")
    parser.add_argument("--lease", type=float, default=8, help="lease in seconds")
    args = parser.parse_args()
    args.dsn = fresh_database(args.dsn)
    try:
        asyncio.run(demo(args))
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()
