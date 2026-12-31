"""Rehearses a deploy on this machine: python deploy/rehearse.py

It builds the production image, starts exactly what the server runs, and then deploys
again while events keep coming in and webhooks are being delivered.
"""

import asyncio
import secrets
import ssl
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

import httpx

HERE = Path(__file__).parent
IMAGE = "relayq:rehearsal"
COMPOSE = ["--project-name", "relayq-rehearsal", "--file", "compose.yaml"]
COMPOSE += ["--file", "rehearsal.yaml", "--env-file", "rehearsal.env"]
SITE = "https://localhost:18443"
SECONDS = 12


def run(*command: str) -> str:
    done = subprocess.run(command, cwd=HERE, capture_output=True, text=True, encoding="utf-8")
    if done.returncode:
        sys.exit(f"{' '.join(command)}\n{done.stdout}{done.stderr}")
    return done.stdout


def compose(*arguments: str) -> str:
    return run("docker", "compose", *COMPOSE, *arguments)


def deploy() -> float:
    """The commands of up.sh, which needs a Unix shell. Returns how long they took."""
    begin = time.monotonic()
    script = (HERE / "up.sh").read_text(encoding="utf-8")
    commands = [line for line in script.splitlines() if line.startswith("docker compose")]
    assert len(commands) == 2, "up.sh has changed"
    for line in commands:
        compose(*line.split('"$@"')[1].split())
    return time.monotonic() - begin


def check(what: str, ok: object) -> None:
    print(f"  {'ok' if ok else 'FAILED':8}{what}")
    if not ok:
        print(compose("logs", "--tail", "40"))
        sys.exit(1)


async def send_events(client: httpx.AsyncClient, until: float) -> tuple[list[str], int]:
    """Ten per second. Repeats a request that got no good answer, as the README says."""
    sent, repeats = [], 0

    async def one() -> None:
        nonlocal repeats
        key = {"idempotency-key": secrets.token_hex(8)}
        while True:
            try:
                answer = await client.post("/v1/events", json={"type": "test"}, headers=key)
                if answer.status_code == 202:
                    sent.append(answer.json()["id"])
                    return
            except httpx.TransportError:
                pass
            repeats += 1
            await asyncio.sleep(0.5)

    async with asyncio.TaskGroup() as group:
        while time.monotonic() < until:
            group.create_task(one())
            await asyncio.sleep(0.1)
    return sent, repeats


async def rehearse(key: str) -> None:
    print(f"First deploy took {deploy():.0f} s")
    # Caddy signs for localhost with its own authority.
    root = compose("exec", "caddy", "cat", "/data/caddy/pki/authorities/local/root.crt")
    trust = ssl.create_default_context(cadata=root)
    async with httpx.AsyncClient(
        base_url=SITE, verify=trust, timeout=40, trust_env=False
    ) as client:
        for path in (
            "/metrics",
            "/metrics/",
            "//metrics",
            "/%6detrics",
            "/METRICS",
            "/x/../metrics",
        ):
            answer = await client.get(httpx.URL(SITE, raw_path=path.encode()))
            check(f"{path} is not public", "jobs_total" not in answer.text)
        login = await client.post("/login", content=f"key={key}")
        check("the login cookie is only sent over HTTPS", "Secure" in login.headers["set-cookie"])
        plain = await httpx.AsyncClient(trust_env=False).get("http://localhost:18080/")
        check("HTTP redirects to HTTPS", plain.headers.get("location", "").startswith("https:"))
        user = compose("exec", "api", "python", "-c", "import os; print(os.getuid())")
        check("the services do not run as root", user.strip() == "10001")

        client.headers["authorization"] = f"Bearer {key}"
        endpoint = {"url": "http://receiver:9000/"}
        check(
            "an endpoint can be registered",
            (await client.post("/v1/endpoints", json=endpoint)).is_success,
        )
        old = compose("ps", "--quiet", "worker-1", "worker-2").split()

        sending = asyncio.create_task(send_events(client, time.monotonic() + SECONDS))
        await asyncio.sleep(3)
        # A new label makes compose replace every service, as a new image would.
        run("docker", "build", "--quiet", "--tag", IMAGE, "--label", f"deploy={time.time()}", "..")
        took = await asyncio.to_thread(deploy)
        sent, repeats = await sending
        new = compose("ps", "--quiet", "worker-1", "worker-2").split()
        check(f"both workers were replaced within {took:.0f} s", not set(old) & set(new))

        for _ in range(60):
            left = (await client.get("/v1/jobs?state=ready")).json()["jobs"]
            left += (await client.get("/v1/jobs?state=running")).json()["jobs"]
            if not left:
                break
            await asyncio.sleep(1)
        check(f"all {len(sent)} events were delivered", not left)

    got = Counter(
        line.split()[-1] for line in compose("logs", "receiver").splitlines() if " got " in line
    )
    missing = set(sent) - set(got)
    check(f"the receiver got each of them (missing: {len(missing)})", not missing)
    check(
        "none was sent twice, because the old workers finished their jobs", max(got.values()) == 1
    )
    outcomes = compose(
        *("exec", "postgres", "psql", "-U", "relayq", "-Atc"),
        "SELECT outcome, count(*) FROM job_attempts GROUP BY 1",
    )
    print(f"  attempts: {outcomes.strip()}\n  requests that had to be repeated: {repeats}")


def main() -> None:
    key = secrets.token_urlsafe(24)
    (HERE / "rds-ca.pem").touch()  # the database on this machine has no certificate
    (HERE / "rehearsal.env").write_text(
        f"IMAGE={IMAGE}\nAPI_KEY={key}\nDOMAIN=localhost\n"
        "DATABASE_URL=postgresql://relayq@postgres/relayq\n",
        encoding="utf-8",
    )
    run("docker", "build", "--tag", IMAGE, "..")
    try:
        compose("up", "--detach", "--wait", "postgres", "receiver")
        asyncio.run(rehearse(key))
        print("The rehearsal went well.")
    finally:
        compose("down", "--volumes")


if __name__ == "__main__":
    main()
