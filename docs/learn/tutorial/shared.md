# 10. Share the work

<!-- lane: postgres -->

In this step the same project runs on a second target: a PostgreSQL database
that several workers share. One worker reads the orders and another does the
rest, and the values pass between them through the database.

## Before you start

You need the project from [step 9](backfill.md) and a PostgreSQL server,
version 14 or newer. For the tutorial, a throwaway one in Docker is enough.
It accepts connections from this machine only, without a password:

<!-- lane: skip the lane starts its own disposable server -->
```sh
docker run --detach --name rflow-tutorial-db \
  --env POSTGRES_HOST_AUTH_METHOD=trust \
  --publish 127.0.0.1:5432:5432 postgres:16
```

## Write it

Add a target named `shared` to `rflow_project.yml`:

```yaml title="rflow_project.yml" hl_lines="7-11"
--8<-- "examples/tutorial/10-shared/rflow_project.yml"
```

The flow does not change. Create the deployment in the database, then plan
and apply the project to it, as you did for `local`:

```sh
rflow deploy init --target shared > /dev/null
rflow project plan --target shared --out shared-plan.json > /dev/null
rflow project apply shared-plan.json
```

```text title="Output"
applied generation 1 (21 changes)
```

`rflow deploy init` created a schema named `shop` and RustFlow's tables in
it. Nothing else is installed on the server.

## Run it with two workers

Ask for the same three days on the new target:

```sh
rflow backfills create orders --partitions 2026-12-01..2026-12-03 --name december --target shared > /dev/null
```

Now run two workers, one after the other. The first may run only
`read_orders`; think of it as the one machine that can reach the export. It
exits when it has had nothing to do for two seconds:

```sh
rflow worker --target shared --logical-id reader --allow-task read_orders --idle-exit 2 | tail -n 1
```

```json title="Output"
{"event": "exited", "exit": "idle",
 "automation": {"requested": 4, "dispatched": 4},
 "claimed": 4, "succeeded": 4,
 "pending": {"ready": 4, "waiting": 4}}
```

`reader` started four runs: the three days of the backfill, and one nightly
tick, because the schedule is applied to this target too. It ran the four
`read_orders` tasks and left the eight other tasks pending. The second
worker runs everything except `read_orders`, and stops when the
backfill ends:

```sh
rflow backfills wait december --target shared --logical-id loader --exclude-task read_orders | tail -n 1
```

```json title="Output"
{
  "event": "backfill",
  "backfill": "december",
  "state": "completed",
  "outcome": {"ended": true, "result": "succeeded"},
  "coverage": {"requests": 3, "succeeded": 3, "failed": 0}
}
```

Every run needed both workers: `reader` produced the list of `Order`
objects, and `loader` received it from the database and computed the
totals.

```sh
cat out/report-2026-12-0*.txt
```

```text title="Output"
Paid orders on 2026-12-01: 40.00
Paid orders on 2026-12-02: 40.00
Paid orders on 2026-12-03: 21.00
```

Nothing is left unfinished on the target:

```sh
rflow runs list --target shared --state active
```

```json title="Output"
{"runs": []}
```

## What happened

A worker is a process that *claims* a task in the database, runs it and
stores the result. PostgreSQL decides who gets each task, so two workers
never run the same one, on one machine or on twenty. Workers do not talk
to each other, and there is no coordinator between them to run or to lose.

What you used to aim the work:

| Option | Effect |
| --- | --- |
| `--allow-task T` | the worker runs only the named tasks |
| `--exclude-task T` | the worker runs everything except them |
| `--idle-exit SECONDS` | the worker exits after that long with nothing to do |
| `--logical-id NAME` | the worker's name in listings |

In production a worker is usually `rflow worker --target shared` under
systemd or in a container, or the scheduled `rflow run --target shared`
from [step 8](schedule.md) on each machine.
[Create a shared deployment](../../guides/deploy/shared-deployment.md)
covers TLS and passwords, [Set up database roles](../../guides/deploy/database-roles.md)
the roles, and [Choose which worker runs a task](../../guides/deploy/placement.md)
worker placement.

!!! warning

    The throwaway server has no password and no TLS, which is acceptable
    only on `127.0.0.1`. Remove it when you are done:
    `docker rm --force rflow-tutorial-db`.

## Recap

- A target with a `postgres` backend is a shared deployment. The same
  project and the same commands work on it.
- Workers claim tasks from the database. Values pass from one worker to
  another through it.
- You choose what each worker may run. RustFlow does not start machines
  for you.

## Next

A lot has run by now. In [11. See what happened](observe.md) you look back
at it.
