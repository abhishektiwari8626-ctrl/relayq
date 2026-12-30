# relayq

A job queue on PostgreSQL that does not lose work when workers crash. It will
become a webhook delivery service; the full plan is in [SPEC.md](SPEC.md).

**Status: Phase 1 of 8.** The queue core exists and is tested. There is no
worker process, API or webhook delivery yet.

## Run the tests

Needs [uv](https://docs.astral.sh/uv/) and Docker.

```
docker compose up -d --wait
uv run pytest
```

The tests use a real PostgreSQL 16. They create their own temporary database and
drop it afterwards.

To create the tables in the development database, set `DATABASE_URL` to
`postgresql://relayq@127.0.0.1:54329/relayq` and run `uv run relayq migrate`.
