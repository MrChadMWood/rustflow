# Run maintenance
<!-- generated: status retention -->
<!-- end generated: status retention -->

A deployment keeps itself tidy through **maintenance jobs**: removing old
runs and values, reaping gone workers, exporting catalogs, lineage and
history. Workers run them between tasks, so there is no extra process to
run; on a SQLite target you start the ones that delete when you choose.

## Example

Start from a project applied to a SQLite target, with a retention rule
that keeps the newest run of each flow:

```python title="flows/orders.py"
--8<-- "examples/guides/maintenance/flows/orders.py"
```

```yaml title="rflow_project.yml" hl_lines="7-9"
--8<-- "examples/guides/maintenance/rflow_project.yml"
```

```sh
rflow deploy init --target prod > /dev/null
rflow project plan --target prod --out plan.json 2> /dev/null > /dev/null
rflow project apply plan.json > /dev/null
for day in 1 2 3; do rflow run --target prod orders --run-id orders-$day > /dev/null; done
```

A SQLite target removes nothing on its own. See what a cleanup would
remove, without writing anything:

```sh
rflow maintenance run --target prod --dry-run
```

```json title="Output"
{
  "dry_run": true,
  "automatic": {"value": false, "origin": "derived"},
  "jobs": [
    {"kind": "artifacts.sweep", "removed": [], "skipped": {"code": "SWEEP_OFF", "message": "…"}},
    {"kind": "catalog.export", "removed": [], "skipped": {"code": "NO_CATALOG_DESTINATION", "message": "…"}},
    {"kind": "retention.automation", "removed": []},
    {"kind": "retention.runs", "removed": ["orders-1", "orders-2"]},
    {"kind": "retention.values", "removed": []},
    {"kind": "workers.reap", "removed": []}
  ]
}
```

Then remove it:

```sh
rflow maintenance run --target prod --job retention.runs
```

```json title="Output"
{"dry_run": false, "jobs": [{"kind": "retention.runs", "removed": ["orders-1", "orders-2"], "more": false}]}
```

`--job KIND` chooses jobs and repeats; without it, every job that deletes
runs, whether it is due or not, under the same rules as a worker. Pinned,
unfinished and otherwise kept runs stay
([Keep and remove old runs and values](retention.md)).

## See the state of each job

```sh
rflow maintenance status --target prod
```

```json title="Output"
{
  "automatic": {"value": false, "origin": "derived"},
  "jobs": [
    {"kind": "artifacts.sweep", "deletes": true, "due": false, "state": "idle"},
    "…"
  ]
}
```

`automatic` says whether workers run the jobs that delete on their own,
and whether that value is `derived` or set in the file. Each job shows
whether it `deletes`, whether it is `due`, its lease, its last success and
the items removed so far.

## Let workers clean up on their own

The jobs that delete run on their own only where the target's
`auto-maintenance` is on: derived on for PostgreSQL, off for SQLite. Set
it either way on the target and apply the project:

```yaml
targets:
  prod:
    backend: {sqlite: .rflow/prod.db}
    auto-maintenance: true
```

Then any idle worker that holds a role for a due job claims it, performs
one bounded step and completes it. A worker about to exit with
`--idle-exit`, and the [scheduled command](scheduled-command.md), first
take each due job they may. With no worker running nothing is lost; the
job is overdue.

| Job | Role | Does |
| --- | --- | --- |
| `retention.runs` | `retention` | removes finished runs the policy no longer keeps |
| `retention.values` | `retention` | lets go stored values the policy no longer keeps |
| `retention.automation` | `retention` | removes old schedule and sensor evaluations and requests |
| `artifacts.sweep` | `retention` | with `retention.orphans.sweep: true`, removes unreferenced artifact-store objects |
| `workers.reap` | `retention` | deletes registrations of drained or long-unseen workers that ran nothing |
| `catalog.export` | `catalog` | publishes the [catalog](../observe/catalog.md) to its destinations |
| `lineage.emit`, `lineage.import` | `lineage` | writes and reads [OpenLineage events](../observe/openlineage.md) |
| `history.export` | `history` | archives [run history](../observe/history.md) |

## Keep maintenance off some workers

Start a worker with `--role tasks` or `--no-maintenance` to keep it to
tasks, for example on a node that must only run task code. At least one
worker should then take maintenance, or run it on its own schedule with the
[scheduled command](scheduled-command.md):
`rflow run --target prod --role maintenance --max-wall 5m`. A worker that
declares its roles takes the jobs they allow on either backend.

??? note "Details"

    - A job is claimed under a lease on the database clock, like a task
      attempt, so exactly one worker holds it. A worker that stops in a
      step loses the job when the lease ends; the next worker goes on and
      a late completion is refused.
    - Each step removes at most `maintenance.max-items` items (at most
      256) and only rolls forward; a step that leaves work keeps the job
      due.
    - The export jobs probe read-only before they claim, so a store with
      nothing new is no work; an idle resident worker probes at most once
      a minute.
    - `rflow workers inspect INCARNATION` lists the jobs a worker may
      claim, with the reason for those it may not (`not_automatic`, for
      example). A worker's `exited` event lists the steps it took.
    - The idle age of `workers.reap` is `retention.workers.idle`, default
      one day.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `RETENTION_ON_DEMAND` warning from `rflow project plan` | a retention rule on a target that deletes nothing on its own | run `rflow maintenance run`, or set `auto-maintenance: true` |
| `MAINTENANCE_JOB` | `--job` names a job that deletes nothing, or no job | choose a deleting job from the table |
| a job stays `due` | no live worker holds its role | start one with that role, or run `rflow maintenance run` |

## Related

- [`rflow deploy`](../../reference/cli/deploy.md), which lists
  `rflow maintenance`, and the [project file](../../reference/project-file.md)
- [Keep and remove old runs and values](retention.md)
- [SQLite and PostgreSQL](../../concepts/stores.md)
