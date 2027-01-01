# Keep and remove old runs and values
<!-- generated: status retention -->
<!-- end generated: status retention -->

A deployment keeps every run until its project says otherwise. Set
`retention.runs` in `rflow_project.yml` when old runs should go, and pin
the runs you must keep. Each removed run leaves a small **tombstone**, so
its id still answers and is never reused.

## Example

Start from a project applied to a target. Keep the newest two runs of each
flow, and failed runs for 90 days:

```python title="flows/orders.py"
--8<-- "examples/guides/retention/flows/orders.py"
```

```yaml title="rflow_project.yml" hl_lines="7-11"
--8<-- "examples/guides/retention/rflow_project.yml"
```

```sh
rflow deploy init --target prod > /dev/null
rflow project plan --target prod --out plan.json 2> /dev/null > /dev/null
rflow project apply plan.json > /dev/null
for day in 1 2 3 4; do rflow run --target prod orders --run-id orders-$day > /dev/null; done
```

Pin the first run, then ask which runs would go:

```sh
rflow retention pin orders-1 --reason "audit 2027-Q1" --target prod > /dev/null
rflow retention explain --target prod
```

```json title="Output"
{
  "policy": {"keep_last": 2, "keep_for_ms": null, "failed_keep_for_ms": 7776000000},
  "runs": [
    {"run": "orders-1", "state": "kept", "reasons": ["pinned"]},
    {"run": "orders-2", "state": "due", "reasons": ["keep_last"]},
    {"run": "orders-3", "state": "kept", "reasons": ["keep_last"]},
    {"run": "orders-4", "state": "kept", "reasons": ["keep_last"]}
  ],
  "next": null
}
```

`orders-2` is `due`: the next removal step takes it. `orders-1` is older
still, but pinned. Remove what is due now with a
[maintenance run](maintenance.md); on a PostgreSQL target the workers do
it on their own:

```sh
rflow maintenance run --target prod --job retention.runs > /dev/null
rflow deploy inspect --run-id orders-2 --target prod
```

```json title="Output"
{
  "run": "orders-2",
  "state": "removed",
  "outcome": "succeeded",
  "tombstone": {"flow": "orders", "rule": "keep_last", "policy_generation": 1,
                "removed_at_ms": "…", "archive_batch": null}
}
```

The removed run answers from its tombstone: its flow, outcome, the rule
that removed it and when. Its id stays taken:

```sh
rflow deploy submit --flow orders --run-id orders-2 --target prod
```

```text title="Standard error, exit status 2"
rflow: RUN_EXPIRED: run orders-2 was removed by retention; its id is not reused
```

## Choose the rules

The rules are a union: a finished run stays while **any** rule you set
keeps it. With no `retention.runs` nothing is ever removed.

| Rule | Keeps |
| --- | --- |
| `keep-for: 30d` | every finished run younger than this, counted from when it finished |
| `keep-last: N` | the newest N finished runs of each flow |
| `failed.keep-for: 90d` | a failed run younger than this |
| `keep-for: forever` | every run |

Apply a change with `rflow project plan` and `rflow project apply`. A run
the new policy keeps is not removed, even if a removal had started.

## Runs that are always kept

Whatever the rules say, a run stays while it is unfinished or pinned, has a
held or deferred task, is the parent of a retained rerun, holds the newest
record of an asset partition, or has history or OpenLineage events not yet
exported. `rflow retention explain RUN` names the reason, such as
`pinned`, `held_task`, `linked_rerun`, `current_record`,
`unexported_history` or `unconsumed`. `rflow retention unpin RUN` lets a
pinned run go.

## Archive runs before they go

Without a history destination a removed run keeps only its tombstone, and
`rflow project plan` warns `HISTORY_NOT_ARCHIVED`. Declare one, and a run
is removed only after its history is written there;
`rflow deploy inspect` then reads the removed run back from the archive.
See [Export run history](../observe/history.md).

## Let old values go

Values can go long before their runs. `retention.values` removes the
stored value of a task output and keeps the run, the attempt and the
output's size and digest:

```yaml
retention:
  values:
    keep-for: 14d
    keep-last: 5
```

A task or a rerun that needs an expired value is refused with
`RERUN_INPUT_EXPIRED`, which names the value; rerun with `--upstream` to
compute it again, or put the exact bytes back with
`rflow artifact-restore TASK FILE --run-id RUN`. **Every value of a task
that writes an asset is kept.**

??? note "Details"

    - **Consumers.** A version of an asset that a consumer
      (`ASSET.unconsumed()`) has not confirmed or skipped is kept, with its
      run, for reason `unconsumed`, however old. Skip versions that will
      never be loaded with `rflow consumers skip NAME --limit N`
      ([Load each new version once](../data/consumers.md)).
    - **Unreferenced artifacts.** `retention.orphans: {sweep: true, grace:
      7d}` turns on the `artifacts.sweep` job, which removes store objects
      no value names, older than `grace`, in two passes at least an hour
      apart. It is off by default. The store and prefix belong to the
      deployment: the sweep removes every object there it does not name.
    - **Automation records.** `retention.automation.evaluations.keep-last`
      and `retention.automation.requests.keep-for` let old schedule, sensor
      and backfill evaluations and their requests go;
      `rflow retention explain-automation NAME` says why they stay.
    - **Plan revisions.** With `retention.plans`, a plan revision only
      removed runs used goes too; without it, every revision is kept.
    - **How removal works.** One step marks the runs to remove `expiring`;
      later steps each delete at most `maintenance.max-items` rows of one
      run, the run itself last. A worker stopped halfway leaves the run
      `expiring` and the next one finishes it. The database refuses to
      delete part of a run that is not expiring.
    - **Restored copies** keep the tombstones and expired values of their
      source ([Restore a deployment](restore.md)).

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `RUN_EXPIRED` | the run id was removed by retention | submit under a new id |
| `RERUN_INPUT_EXPIRED` | a rerun needs a value that expired | add `--upstream`, or restore the value |
| `RETENTION_ON_DEMAND` warning | a SQLite target removes nothing on its own | `rflow maintenance run --target T`, or `auto-maintenance: true` |
| `HISTORY_NOT_ARCHIVED` warning | removed runs keep only their tombstones | declare a history destination |
| a run stays though its rules let it go | a kept reason applies | `rflow retention explain RUN` |

## Related

- [Run maintenance](maintenance.md) and the
  [project file](../../reference/project-file.md)
- [`rflow rerun`](../../reference/cli/rerun.md) and
  [`rflow artifact-restore`](../../reference/cli/artifact-restore.md)
- [SQLite and PostgreSQL](../../concepts/stores.md)
