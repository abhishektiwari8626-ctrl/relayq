"""A PostgreSQL server that may be crashed at will."""

import contextlib
import random
import subprocess
import time
import uuid
from collections.abc import Sequence

import psycopg


class CrashablePostgres:
    """A private PostgreSQL container, so crashing it disturbs nobody else."""

    def __init__(self, ports: Sequence[int] | None = None, *, settings: Sequence[str] = ()) -> None:
        # The port has to stay ours while the server is down, so it is chosen from
        # below the ranges that Windows and Linux hand out by themselves. Asking the
        # system for a free port is not enough: with Docker Desktop, the port must
        # also be free inside Docker's virtual machine.
        ports = ports or random.sample(range(20_000, 30_000), 5)
        for port in ports:
            self.name = f"relayq-test-{uuid.uuid4().hex[:12]}"
            self.port = port
            self.dsn = f"postgresql://relayq@127.0.0.1:{port}/relayq"
            try:
                _docker(
                    "run", "--detach", "--name", self.name,
                    "--env", "POSTGRES_USER=relayq", "--env", "POSTGRES_HOST_AUTH_METHOD=trust",
                    "--publish", f"127.0.0.1:{port}:5432", "postgres:16",
                    *(part for setting in settings for part in ("-c", setting)),
                )  # fmt: skip
                self._wait_until_ready()
                return
            except RuntimeError as e:
                self.close()
                if "port" not in str(e) or port == ports[-1]:
                    raise
            except BaseException:
                self.close()
                raise

    def crash(self):
        _docker("kill", self.name)  # SIGKILL: no clean shutdown, recovery on start

    def start(self):
        _docker("start", self.name)
        self._wait_until_ready()

    def close(self):
        _docker("rm", "--force", "--volumes", self.name)

    def _wait_until_ready(self):
        give_up = time.monotonic() + 60
        while True:
            with contextlib.suppress(psycopg.OperationalError):
                psycopg.connect(self.dsn, connect_timeout=2).close()
                return
            assert time.monotonic() < give_up, "PostgreSQL did not start"
            time.sleep(0.1)


def _docker(*args):
    done = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=120)
    if done.returncode != 0:
        raise RuntimeError(f"docker {args[0]} failed: {done.stderr.strip()}")
