# Free hosting with Render and Neon

[Render](https://render.com) runs relayq and [Neon](https://neon.com) keeps its PostgreSQL
database. This is good for showing it to somebody, not for real customers: **it falls asleep
after 15 minutes without a visitor.** The next visit wakes it up, which takes about a minute.

Nothing is lost while it sleeps, because every event is in the database. But nothing is
delivered either: retries wait until somebody opens the page or sends an event.

## Set it up

1. On Neon, create a project with PostgreSQL 16 in the region **Singapore**. Press "Connect",
   switch "Connection pooling" **off**, and copy the connection string. It contains the
   password, so treat it like one.
2. On Render, choose New, then Blueprint, and pick your copy of this repository. Render reads
   [render.yaml](../render.yaml) and asks for `DATABASE_URL`: paste the string from Neon.
3. When the service is live, open its address. To sign in, copy `API_KEY` from the service's
   Environment page. Render made it up, and nobody else knows it.

Every push to `main` is deployed as soon as its tests have passed. The tables are created and
updated when the service starts.

## What is different here

`relayq all` runs the migrations, the API and one worker in a single process, because the free
plan has no separate workers. If one part breaks, the whole process ends and Render starts it
again. `/metrics` needs the `API_KEY` here, since nothing in front of it hides it.

One process also means that there is no second worker to take over while it restarts. The jobs
wait, and continue afterwards.

## Limits

Read these again before you rely on them, they change:
[Render](https://render.com/docs/free), [Neon](https://neon.com/pricing).

- Render: 750 hours a month, 0.1 CPU and 512 MB of memory. Without a card, a service that uses
  up its traffic is paused until the next month. Render sometimes asks for a card to check who
  you are.
- Neon: 100 compute hours a month, which is about 400 hours of the smallest size. Neon stays
  awake as long as relayq does, so do not use a service that visits the page all day to keep it
  from sleeping: the hours would run out in the middle of the month.
