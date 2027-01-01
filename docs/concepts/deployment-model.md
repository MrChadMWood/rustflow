# The deployment model

A RustFlow deployment is a database, not a service. Everything that
matters, plans, runs, schedules, leases and results, lives in the store:
one SQLite file, or one schema of a PostgreSQL database. The `rflow`
processes that do the work are started by something you already have,
such as cron, a systemd timer, a Kubernetes CronJob or a CI job, do what
is due and exit. Nothing has to stay up between them.

```mermaid
sequenceDiagram
    participant S as Your scheduler
    participant W as rflow run --target prod
    participant D as Store
    S->>W: start (for example every 5 minutes)
    W->>D: is the applied project current?
    W->>D: due schedule ticks, triggers, backfill members
    D-->>W: new runs, created once per tick
    loop until nothing it may run is left
        W->>D: claim a task (lease)
        W->>W: run the task in a Python process
        W->>D: accept the result
    end
    W-->>S: exit, with what is left in "pending"
    Note over S,D: Between invocations nothing runs.<br>The next one starts from the store.
```

## Why there is no resident service

There is no scheduler daemon, API server or message broker to deploy,
upgrade or keep alive. A worker does the automation work itself: on each
pass it asks the store which schedule ticks are due, which triggers have a
new event and which backfill members can be admitted, and creates the
runs for them, each in a transaction keyed by the tick, event or member.
Two workers that look at the same time create the run once.

The cost is latency. A schedule's tick is acted on when a worker next
looks, not at the exact second. If you need a reaction in under a second,
run a long-lived worker, or choose another tool
([trade-offs](trade-offs.md)).

## The single scheduled-job command

`rflow run --target T [FLOW]` is the command you schedule. It checks that
the target applied the project as it is now, optionally starts a new run
of `FLOW`, and then works as one `rflow worker --once`: it runs every
unfinished run of the deployment that it may run, does due maintenance,
and exits when nothing it may do is left or a bound such as `--max-wall`
is reached. Its last line is an `exited` event whose `pending` counts
tell your scheduler whether work is left for the next invocation.

Because the command always continues from the store, it does not matter
which host runs it, or whether the previous invocation was killed:

- a task that had finished keeps its result;
- a task whose worker disappeared is recovered when its lease ends, under
  its loss policy;
- ticks missed while nothing ran are found by the next invocation, and the
  schedule's `catchup` setting decides which of them run (by default the
  latest).

## When a long-lived worker helps

`rflow worker` is the same loop without the exit. Run it when tasks should
start within seconds of becoming ready, or when the work is more than one
scheduled invocation can finish. Several workers, on several machines,
share one PostgreSQL deployment; the database serializes their claims,
and no worker talks to another. A worker stops cleanly on SIGTERM: it
admits nothing new, finishes what it holds and exits.

| | Scheduled command | Long-lived worker |
| --- | --- | --- |
| Started by | your scheduler, per invocation | your service manager, once |
| Ends | when nothing it may run is left, or at a bound | on SIGTERM, a drain or `--idle-exit` |
| Picks up new work | at the next invocation | on its next pass |
| Store | SQLite or PostgreSQL | SQLite (one host) or PostgreSQL |

## What the store must give you

The store is the only shared component, so its properties are the
deployment's. A SQLite store needs a local filesystem on one host
([Supported platforms](../reference/platforms.md)). A PostgreSQL store is
shared by every worker, and its server's clock is the only clock used for
leases. Values larger than the store keeps inline need an artifact store
that every worker can reach.

## Related

- [The one scheduled command](../guides/deploy/scheduled-command.md),
  [Create a shared deployment](../guides/deploy/shared-deployment.md) and
  [Run workers](../guides/deploy/workers.md) are the matching guides.
- [Run flows on a schedule](../guides/automate/schedules.md) covers ticks
  and catch-up.
- [How a run executes](execution.md) follows one task through a worker.
- [SQLite and PostgreSQL](stores.md) compares the stores.
