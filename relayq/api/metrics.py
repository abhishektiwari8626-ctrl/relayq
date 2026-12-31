"""What the database knows about the queue, as Prometheus text.

The workers serve the rest themselves (METRICS_PORT): how long claims and deliveries
take is known only to the process that measured it.
"""

from collections.abc import Iterator

from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric
from psycopg import AsyncConnection

from relayq.api.queries import fetch

STATES = ("ready", "running", "succeeded", "dead", "cancelled")
OUTCOMES = ("succeeded", "failed", "lease_expired", "released")


async def metrics(conn: AsyncConnection) -> bytes:
    found = await fetch(conn, "job_counts")
    jobs = dict.fromkeys(STATES, 0) | {row["state"]: row["number"] for row in found}
    found = await fetch(conn, "attempt_counts")
    attempts = dict.fromkeys(OUTCOMES, 0) | {row["outcome"]: row["number"] for row in found}
    [oldest] = await fetch(conn, "oldest_ready", customer=None)
    [transaction] = await fetch(conn, "oldest_transaction")
    dead_rows = {row["table"]: row["number"] for row in await fetch(conn, "dead_tuples")}

    class Collector:
        def collect(self) -> Iterator[Metric]:
            yield _by("state", GaugeMetricFamily, "jobs_total", "Jobs by state", jobs)
            yield GaugeMetricFamily(
                "oldest_ready_age_seconds",
                "How long the oldest due job has been waiting, for a worker or its receiver",
                oldest["age"],
            )
            yield GaugeMetricFamily(
                "oldest_unserved_age_seconds",
                "The same, without endpoints that a worker is busy with. Alert on this one.",
                oldest["unserved"],
            )
            yield GaugeMetricFamily(
                "oldest_transaction_age_seconds",
                "How long the oldest open transaction keeps VACUUM from cleaning up",
                transaction["age"],
            )
            yield _by("outcome", CounterMetricFamily, "attempts", "Finished attempts", attempts)
            yield _by(
                "table",
                GaugeMetricFamily,
                "dead_tuples",
                "Old row versions that VACUUM has not removed yet",
                dead_rows,
            )

    registry = CollectorRegistry(auto_describe=False)
    registry.register(Collector())
    return generate_latest(registry)


def _by(
    label: str, family: type[Metric], name: str, description: str, numbers: dict[str, int]
) -> Metric:
    metric = family(name, description, labels=[label])
    for value, number in numbers.items():
        metric.add_metric([value], number)
    return metric
