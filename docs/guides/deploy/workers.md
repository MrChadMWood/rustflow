# Run workers
<!-- generated: status workers -->
<!-- end generated: status workers -->

A worker is an `rflow worker` process that claims ready tasks of a
deployment, runs them and stores the results. Run one on every host that
should do work, as a long-running service or as a bounded job that exits.

## Example

Start from a project applied to a target `prod`, with three runs
submitted and waiting:

```python title="flows/orders.py"
--8<-- "examples/guides/scheduled-command/flows/orders.py"
```

```yaml title="rflow_project.yml"
--8<-- "examples/guides/scheduled-command/rflow_project.yml"
```

```sh
rflow deploy init --target prod > /dev/null
rflow project plan --target prod --out plan.json > /dev/null
rflow project apply plan.json > /dev/null
for day in 1 2 3; do rflow deploy submit --flow orders --run-id orders-$day --target prod > /dev/null; done
```

Start a worker named `node-a` with two slots, bounded to two claims. The
last line it prints is its `exited` event:

```sh
rflow worker --target prod --logical-id node-a --slots 2 --max-items 2 | tail -n 1
```

```json title="Output"
{"event": "exited", "exit": "bounded", "claimed": 2, "succeeded": 2, "failed": 0,
 "pending": {"ready": "…", "waiting": "…", "running": 0, "held": 0}}
```

It stopped claiming after two tasks and exited `0` with `"exit":
"bounded"`. `pending` is what is left on the whole deployment, so a
scheduler can tell an idle exit from one that leaves work behind. A second
worker finishes the rest and exits after one second with nothing to do:

```sh
rflow worker --target prod --logical-id node-a --idle-exit 1 | tail -n 1
```

```json title="Output"
{"event": "exited", "exit": "idle", "claimed": 4, "succeeded": 4,
 "runs": {"succeeded": 3, "failed": 0, "unsuccessful": []},
 "pending": {"ready": 0, "waiting": 0, "running": 0, "held": 0}}
```

## See who is running

```sh
rflow workers list --target prod
```

```json title="Output"
{
  "workers": [
    {"logical_id": "node-a", "incarnation": "…", "host": "…", "exited": true,
     "draining": false, "capability": {"os": "linux", "slots": "…"}},
    {"logical_id": "node-a", "incarnation": "…", "host": "…", "exited": true,
     "draining": false, "capability": {"os": "linux", "slots": "…"}}
  ],
  "next": null
}
```

Each process registers a new **incarnation**. A restarted `node-a` is a
new incarnation with the same `--logical-id`. While one incarnation of a
name is live, another is refused:

```sh
rflow worker --target prod --logical-id node-b > node-b.log 2>&1 &
until grep -q registered node-b.log; do sleep 0.2; done
rflow worker --target prod --logical-id node-b --idle-exit 1
```

```text title="Standard error, exit status 2"
rflow: WORKER_SLOT_LIVE: logical worker node-b already has the live incarnation … on …, seen … ms ago; stop it, wait 30000 ms after it stops, or start this one with --replace …; nothing was written
```

## Drain and replace a worker

Drain `node-b` from any host. It claims nothing new, finishes what it
holds and exits `0` with `"exit": "drained"`:

```sh
id=$(head -n 1 node-b.log | python -c 'import json, sys; print(json.load(sys.stdin)["incarnation"])')
rflow workers drain "$id" --target prod
until grep -q '"event":"exited"' node-b.log; do sleep 0.2; done
```

```json title="Output"
{"found": true, "incarnation": "…", "drain_requested_at_ms": "…"}
```

SIGTERM or Ctrl-C drains the same way; a second signal stops the worker at
once (exit `3`). `rflow worker --logical-id node-b --replace ID` registers a
replacement and drains `ID` in one step, so there is no moment with
neither or both claiming.

## Choose what a worker does

| Option | Meaning |
| --- | --- |
| `--slots N` | task bodies run at once, 1 to 64 (default 1) |
| `--role R` | claim only this work: `tasks`, `automation` (schedules and sensors), `retention`, `catalog`, `lineage`, `history`, `maintenance`, `maintenance:KIND`, or `all` (the default); repeatable |
| `--allow-task T`, `--exclude-task T` | run only, or never, these tasks (also `--allow-group`, `--exclude-group`) |
| `--idle-exit SECONDS` | exit after this long with nothing to do |
| `--max-wall DURATION`, `--max-items N` | stop claiming after this long, or after N claims, finish and exit `bounded` |
| `--once` | do the work available now and exit; with none, exit without registering |
| `--no-maintenance` | claim no [maintenance job](maintenance.md) |

Roles route work; they are not isolation. Anyone with the deployment's
credentials can start a worker with any role; database permissions are the
enforcement ([Set up database roles](database-roles.md)). Which tasks a
worker may claim beyond this is in
[Choose which worker runs a task](placement.md).

Only the flow file is stored when a project is applied. Packages that tasks
import are read from the worker's Python on each attempt, so pin them in
the worker image and roll it out to every worker together.

??? note "Details"

    - A worker records a heartbeat every 5 seconds on the database clock.
      It is **live** while it has not exited and was seen in the last 30
      seconds. Both values are fixed.
    - A worker that exits records its exit, however it ends, so its name is
      free at once. One that dies without exiting holds its name until 30
      seconds after its last heartbeat.
    - When a worker stops renewing its lease (killed, partitioned,
      suspended), any worker recovers the attempt after the lease ends: a
      task declared `loss_policy="retry_safe"` runs again, any other task
      is [held](../run/held-task.md). A late result from the old worker is
      refused.
    - While the database cannot be reached, a worker keeps its running
      bodies, retries with backoff and publishes nothing.
    - `pending` counts tasks that are `ready`, `named_limit`, `not_before`
      (a retry backoff or a later start), `waiting`, `running`, `deferred`
      and `held`; `blocked_runs` counts the runs with held work.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `WORKER_SLOT_LIVE` | another incarnation of the name is live | stop it, wait 30 seconds, or start with `--replace ID` |
| `WORKER_PROFILE_WIDENED` | a flag asks for a role or bound the worker's profile does not allow | narrow the flags, or change the profile in the project |
| an idle exit with `pending.ready` above 0 | the ready tasks are for other workers, queues or roles | `rflow tasks explain --run-id RUN --task T --target T` |

## Related

- [`rflow deploy`](../../reference/cli/deploy.md), which lists `rflow worker`
  and `rflow workers`
- [The one scheduled command](scheduled-command.md): a worker that exits
  when the due work is done
- [How a run executes](../../concepts/execution.md) and
  [Loss, holds and recovery](../../concepts/recovery.md)
