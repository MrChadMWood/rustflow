# Process days in order
<!-- generated: status streams -->
<!-- end generated: status streams -->

Some work must see every day, in order: posting to a ledger, applying
changes to a table, rolling a balance forward. Declare such a task
*ordered*, and each run's task waits until the day before it succeeded. A
failed day then holds back the days after it, instead of letting them run
on a gap.

You need a [project](../automate/projects.md) with a
[schedule](../automate/schedules.md): the position of a run in its stream
is the tick it was started for.

## Example

A project with a paused daily schedule, whose ticks you start by hand:

```yaml title="rflow_project.yml"
--8<-- "examples/guides/streams/rflow_project.yml"
```

A flow whose `post` appends each day's orders to a ledger. `extract` fails
for a day while a file `broken-DAY` exists:

```python title="flows/ledger.py"
--8<-- "examples/guides/streams/flows/ledger.py"
```

`order=True` makes `post` ordered: a run's `post` occupies the position of
its tick in the stream `task:ledger.post`, and runs only after the position
before it succeeded. Nothing else is declared; the stream starts at the
schedule's `start`.

Apply the project, break the second day, and run three days:

```sh
rflow deploy init --target local > /dev/null
rflow project plan --target local --out plan.json > /dev/null
rflow project apply plan.json > /dev/null
touch broken-2026-12-02
rflow run --target local ledger --schedule nightly --tick 2026-12-01T00:00:00Z --run-id day-01 > /dev/null 2>&1
rflow run --target local ledger --schedule nightly --tick 2026-12-02T00:00:00Z --run-id day-02 > /dev/null
```

```text title="Standard error, exit status 1"
rflow: RUN_FAILED: run day-02 failed; see `rflow deploy inspect --run-id day-02 --target local`
```

```sh
rflow run --target local ledger --schedule nightly --tick 2026-12-03T00:00:00Z --run-id day-03 > /dev/null
```

```text title="Standard error"
rflow: run day-03 is still active: task post waits for the position before in stream task:ledger.post, which ended without the required facts; see `rflow streams show task:ledger.post --target local`
```

```sh
cat ledger.txt
```

```text title="Output"
2026-12-01 1250
```

The third day's `extract` succeeded, but its `post` did not run: the run
`day-03` is still active, waiting for the second day. The command exits
`0`, as it does for every run it leaves active (see
[Exit statuses](../../reference/exit-status.md)): the wait is the order
doing its job, and the run goes on once the second day is repaired or
passed. The message names the task, the stream and where to look.

## See why a day waits

```sh
rflow streams show task:ledger.post --target local
```

```json title="Output"
{"stream": {"name": "task:ledger.post", "start": "20261201T000000Z"}, "units": [
  {"label": "2026-12-01T00:00:00Z", "facts": ["succeeded"], "run": "day-01"},
  {"label": "2026-12-02T00:00:00Z", "facts": [], "run": null},
  {"label": "2026-12-03T00:00:00Z", "occupants": [{"run": "day-03", "task": "post",
    "gate": {"reason": "unsatisfied", "predecessor": "20261202T000000Z"},
    "next": "20261202T000000Z ended without the required facts: repair it with rflow rerun --parent RUN, or rflow streams pass task:ledger.post 20261202T000000Z"}]}]}
```

| `gate.reason` | The task waits because | Do |
| --- | --- | --- |
| `unsatisfied` | the position before ended without the required facts | repair it with `rflow rerun --parent RUN`, or pass it |
| `missing` | nobody requested the position before | run its tick, or pass it |
| `pending` | the position before has not finished | wait; with `held: true`, resolve the hold or pass it |
| `no_start_boundary` | the stream has no start | `rflow streams start STREAM --at POSITION` |

`rflow streams list --waiting` lists the streams with waiting tasks.

## Repair the day that failed

Fix the export, and rerun the failed day's tasks from `extract`:

```sh
rm broken-2026-12-02
rflow rerun flows/ledger.py --parent day-02 --run-id day-02-fix --from extract --downstream \
    --target local > /dev/null 2>&1
cat ledger.txt
```

```text title="Output"
2026-12-01 1250
2026-12-02 1250
2026-12-03 1250
```

The repair run occupies the second day, and its success admits the
waiting third day at once. The failed run `day-02` keeps its history.

When a day cannot be repaired, *pass* it instead: `rflow streams pass
task:ledger.post 2026-12-02 --actor NAME --reason TEXT` marks the unit
`passed`, which satisfies the day after it. `rflow streams start STREAM
--at POSITION` moves the first position, the one that needs no
predecessor. Both marks are recorded with the stream, with the actor and
reason, and wake the tasks waiting on it.

## Choose what the day before must show

`order=` takes a mapping instead of `True`:

| Key | Values | Default |
| --- | --- | --- |
| `requires` | `succeeded`, `materialized`, `checked`, or `{any: [...]}` / `{all: [...]}` of them | `succeeded` |
| `otherwise` | `wait`, `skip` or `fail`, for a predecessor that definitively lacks it | `wait` |
| `after` | `previous` (every position) or `recorded` (the nearest earlier one requested) | `previous` |
| `unit` | `strict` (one position per run) or `group` (one run covers several) | `strict` |
| `start` | a date or UTC instant | the schedule's `start` |

An `order` on `asset(...)` orders every task that produces the asset, in
the stream `asset:KEY`. The project file may set `requires`, `otherwise`
and `start` of an ordered task under `flows.settings.FLOW.tasks.TASK.order`,
but cannot make a task ordered. A predecessor that is still running, held
or retrying, and a position nobody requested, always wait.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `rflow run` exits `0` and says the run is still active | its ordered task waits on the position before | `rflow streams show` names the cause and the next step |
| `ORDER_POSITION_MISSING`, exit `2` | a run without a tick, such as `rflow run --target local ledger` | start it with `--schedule NAME --tick INSTANT`, or a backfill of the schedule's ticks |
| `ORDER_UNIT_GROUPED`, exit `2` | a `strict` task's run covers several positions | one run per position, or `unit: group` |
| `ORDER_WAIT_WITH_RUN_LIMIT` plan warning | `max-active-runs` with a waiting ordered task: a repair can queue behind the runs that wait for it | raise the limit, or use `otherwise: skip` |

## Related

- [Ordered tasks and gates](../../reference/project-file.md#ordered-tasks-and-gates)
  in the project file.
- [Check an asset](checks.md): gate a task on another task's or an asset's facts.
- [Run flows on a schedule](../automate/schedules.md).
