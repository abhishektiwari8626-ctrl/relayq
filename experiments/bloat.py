"""One forgotten transaction slows down a whole queue: python -m experiments.bloat

PostgreSQL's UPDATE leaves the old version of a row behind until VACUUM removes it. It may
only remove what no open transaction could still want to see. This puts the same load on
the queue five times, each on a new server, and measures what an open transaction does to
it, and what helps.

It takes about seven minutes and writes docs/slowdown.svg and experiments/bloat.csv. Run it
on Linux: with Docker Desktop, the way from your computer into Docker's virtual machine
takes longer than the claim itself.
"""

import argparse
import asyncio
import contextlib
import csv
import random
import subprocess
import time
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from multiprocessing import cpu_count
from pathlib import Path
from statistics import median

import psycopg

from chaos.postgres import CrashablePostgres, _docker
from experiments.chart import draw
from relayq.cli import migrate
from relayq.queue import queue

DATA = Path(__file__).with_name("bloat.csv")
CHART = Path(__file__).parents[1] / "docs" / "slowdown.svg"
CONSUMERS = 4
PER_SECOND = 800
WARM_UP = 3  # seconds for the processes to start

SETTINGS = (
    # Otherwise a claim also waits for the disk at its commit. On a laptop that takes 1 to
    # 4 ms and changes from minute to minute, which hides what is measured here. The real
    # queue must never run like this: a crash could undo a claim that a worker acts on.
    "synchronous_commit=off",
    # The default of one minute would let this short run end before the first VACUUM.
    # Every run has it, so it does not favour any of them.
    "autovacuum_naptime=5s",
    # For the runs with a replica. The others have them too, to be comparable.
    "wal_level=replica",
    "max_wal_senders=4",
    "wal_keep_size=1GB",
)


@dataclass(frozen=True)
class Scenario:
    name: str
    open_transaction: str = ""  # "", "primary" or "replica"
    settings: tuple[str, ...] = ()
    replica_settings: tuple[str, ...] = ()


SCENARIOS = [
    Scenario("Healthy"),
    Scenario("One transaction left open", "primary"),
    Scenario(
        "Left open, 10 s timeout",
        "primary",
        settings=("idle_in_transaction_session_timeout=10s",),
    ),
    Scenario("Left open on a replica", "replica", replica_settings=("hot_standby_feedback=off",)),
    Scenario(
        "On a replica with feedback",
        "replica",
        replica_settings=("hot_standby_feedback=on", "wal_receiver_status_interval=1s"),
    ),
]


@dataclass
class Result:
    scenario: str
    claim_ms: list[float]  # median for each second
    dead_rows: list[int]  # at the end of each second
    waiting: list[int]  # jobs enqueued and not finished, at the end of each second


# --- The load ----------------------------------------------------------------


def run_async(function, *args):
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        return runner.run(function(*args))


async def produce(dsn: str, begin: float, seconds: int) -> Counter:
    """Enqueue at a steady pace, whatever the consumers do. Returns jobs per second."""
    done = Counter()

    async def lane(offset: int) -> None:
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
            for number in range(offset, PER_SECOND * seconds, lanes):
                await asyncio.sleep(begin + number / PER_SECOND - time.time())
                await queue.enqueue(conn, "work", {"number": number})
                done[int(time.time() - begin)] += 1

    lanes = 8
    await asyncio.gather(*map(lane, range(lanes)))
    return done


async def consume(dsn: str, begin: float, seconds: int, name: str) -> list[tuple[float, float]]:
    """Claim and complete one job after another. Returns (moment, milliseconds) per claim."""
    claims = []
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        await asyncio.sleep(begin - time.time())
        while (now := time.time()) < begin + seconds:
            start = time.perf_counter()
            jobs = await queue.claim(conn, worker=name, limit=1, lease_seconds=30)
            took = time.perf_counter() - start
            if not jobs:
                await asyncio.sleep(0.005)
                continue
            claims.append((now - begin, took * 1000))
            await queue.complete(conn, jobs[0].id, jobs[0].fence)
    return claims


def measure(scenario: Scenario, seconds: int) -> Result:
    with contextlib.ExitStack() as cleanup, ProcessPoolExecutor(CONSUMERS + 1) as pool:
        server = CrashablePostgres(settings=SETTINGS + scenario.settings)
        cleanup.callback(server.close)
        migrate(server.dsn)
        watcher = cleanup.enter_context(psycopg.connect(server.dsn, autocommit=True))

        if scenario.open_transaction:
            dsn = server.dsn
            if scenario.open_transaction == "replica":
                dsn = cleanup.enter_context(replica(server, scenario.replica_settings))
            forgotten = psycopg.connect(dsn)
            cleanup.callback(forgotten.close)
            forgotten.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            forgotten.execute("SELECT count(*) FROM jobs")  # and then nothing more

        begin = time.time() + WARM_UP
        produced = pool.submit(run_async, produce, server.dsn, begin, seconds)
        consumed = [
            pool.submit(run_async, consume, server.dsn, begin, seconds, f"c{number}")
            for number in range(CONSUMERS)
        ]
        dead_rows = []
        for second in range(1, seconds + 1):
            time.sleep(max(0, begin + second - time.time()))
            [(dead,)] = watcher.execute(
                "SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname = 'jobs'"
            )
            dead_rows.append(dead)

        by_second = defaultdict(list)
        for claims in consumed:
            for moment, took in claims.result():
                by_second[int(moment)].append(took)
        enqueued = produced.result()

    waiting, behind = [], 0
    for second in range(seconds):
        behind += enqueued[second] - len(by_second[second])
        waiting.append(max(0, behind))
    claim_ms = [median(by_second[second]) for second in range(seconds)]
    return Result(scenario.name, claim_ms, dead_rows, waiting)


@contextlib.contextmanager
def replica(primary: CrashablePostgres, settings: tuple[str, ...]):
    """A streaming replica of `primary`. Yields its address."""
    _docker(
        *("exec", primary.name, "bash", "-c"),
        "echo 'host replication all all trust' >> $PGDATA/pg_hba.conf && kill -HUP 1",
    )
    network = _inspect(primary.name, "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}")
    # Let the report finish instead of cancelling it. The replica falls behind meanwhile.
    options = " ".join(f"-c {s}" for s in ("max_standby_streaming_delay=-1", *settings))
    name = f"relayq-test-{uuid.uuid4().hex[:12]}"
    # Chosen here for the reason given in CrashablePostgres.
    port = random.randrange(20_000, 30_000)
    _docker(
        *("run", "--detach", "--name", name, "--user", "postgres"),
        *("--publish", f"127.0.0.1:{port}:5432", "postgres:16", "bash", "-c"),
        # Without a fast checkpoint, the copy starts whenever the next one is due.
        f"until pg_basebackup -h {network} -U relayq -D /tmp/replica -R -X stream -c fast; do "
        f"sleep 1; rm -rf /tmp/replica; done; chmod 700 /tmp/replica; "
        f"exec postgres -D /tmp/replica {options}",
    )
    try:
        dsn = f"postgresql://relayq@127.0.0.1:{port}/relayq"
        give_up = time.monotonic() + 30
        while True:
            with contextlib.suppress(psycopg.Error), psycopg.connect(dsn, connect_timeout=2) as c:
                c.execute("SELECT FROM jobs")  # the tables have arrived as well
                break
            if time.monotonic() > give_up:
                raise RuntimeError(f"no replica at {dsn}:\n{_docker_logs(name)}")
            time.sleep(0.2)
        yield dsn
    finally:
        _docker("rm", "--force", "--volumes", name)


def _docker_logs(container: str) -> str:
    done = subprocess.run(["docker", "logs", container], capture_output=True, text=True)
    return done.stdout + done.stderr


def _inspect(container: str, template: str) -> str:
    done = subprocess.run(
        ["docker", "inspect", "--format", template, container],
        capture_output=True, text=True, check=True,
    )  # fmt: skip
    return done.stdout.strip()


# --- The report --------------------------------------------------------------


def table(results: list[Result]) -> str:
    lines = [
        "| | Median claim, first 10 s | Median claim, last 10 s | Most dead rows |"
        " Jobs waiting at the end |",
        "|---|---|---|---|---|",
    ]
    for r in results:
        first, last = median(r.claim_ms[:10]), median(r.claim_ms[-10:])
        lines.append(
            f"| {r.scenario} | {first:.1f} ms | {last:.1f} ms"
            f" | {max(r.dead_rows):,} | {r.waiting[-1]:,} |"
        )
    return "\n".join(lines)


def load() -> list[Result]:
    results = {}
    with DATA.open(newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            result = results.setdefault(row["run"], Result(row["run"], [], [], []))
            result.claim_ms.append(float(row["median_claim_ms"]))
            result.dead_rows.append(int(row["dead_rows"]))
            result.waiting.append(int(row["jobs_waiting"]))
    return list(results.values())


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m experiments.bloat")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--only", type=int, nargs="*", help="numbers of the runs, from 1")
    parser.add_argument("--redraw", action="store_true", help="only draw the CSV file again")
    args = parser.parse_args()
    chosen = [SCENARIOS[n - 1] for n in args.only] if args.only else SCENARIOS

    if args.redraw:
        results = load()
        CHART.write_text(draw(results[:3]), encoding="utf-8", newline="\n")
        print(table(results))
        return

    print(f"{PER_SECOND} jobs per second, {CONSUMERS} consumers, {cpu_count()} processors")
    results = []
    for scenario in chosen:
        results.append(measure(scenario, args.seconds))
        print(table(results[-1:]).splitlines()[-1], flush=True)
    if args.only or args.seconds != 60:
        return  # a trial, not to be published

    with DATA.open("w", newline="", encoding="utf-8") as file:
        out = csv.writer(file, lineterminator="\n")
        out.writerow(["run", "second", "median_claim_ms", "dead_rows", "jobs_waiting"])
        for r in results:
            for second, row in enumerate(zip(r.claim_ms, r.dead_rows, r.waiting, strict=True), 1):
                out.writerow([r.scenario, second, round(row[0], 3), *row[1:]])
    CHART.write_text(draw(results[:3]), encoding="utf-8", newline="\n")
    print(f"\n{table(results)}")


if __name__ == "__main__":
    main()
