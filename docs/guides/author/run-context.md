# Read run parameters
<!-- generated: status run-context -->
<!-- end generated: status run-context -->

A run can carry *parameters*, such as the day to export, given when the
run is started. A task reads them, and which run, flow, task and attempt it
is, with `run_context()`. Use this when one flow serves several inputs
that you choose per run.

You need a [project](../automate/projects.md): parameters are given to runs
of a project's flows.

## Example

A project with one flow:

```yaml title="rflow_project.yml"
--8<-- "examples/guides/run-context/rflow_project.yml"
```

```python title="flows/orders.py"
--8<-- "examples/guides/run-context/flows/orders.py"
```

Start a run with a parameter. `--apply` applies the project to the target
first, and the command then works as a worker until the run is done:

```sh
rflow run --target local orders --apply --run-id orders-2026-12-25 --param day=2026-12-25 > /dev/null 2>&1
rflow inspect --target local --run-id orders-2026-12-25
```

```json title="Output"
{"run": "orders-2026-12-25", "state": "succeeded",
 "context": {"params": {"day": "2026-12-25"}},
 "tasks": {"export": {"state": "succeeded", "value": {
   "run": "orders-2026-12-25", "flow": "orders", "attempt": 1, "day": "2026-12-25"}}}}
```

The task wrote `orders-2026-12-25.csv` in the project directory.

## Give parameters to a run

Each `--param KEY=VALUE` adds one parameter. A key is an identifier of at
most 64 bytes, given once; a value is any string. The parameters are
stored with the run when it is created, as its *context*
`{"params": {...}}`, and never change. The same forms work on
`rflow run --target T FLOW` and `rflow deploy submit --flow FLOW`, which
only submits the run for a worker:

```sh
rflow deploy submit --flow orders --run-id orders-2026-12-26 --param day=2026-12-26 --target local
```

```json title="Output"
{"run": "orders-2026-12-26", "state": "active", "context": {"params": {"day": "2026-12-26"}}}
```

`rflow deploy inspect` and `rflow runs list` show the same `context`.

## Read them in a task

`run_context()` returns the context of the running attempt:

| Attribute | Meaning |
| --- | --- |
| `run`, `flow`, `task`, `attempt` | the run id, the flow (`None` for `rflow run FILE`), the task, and the attempt number from 1 |
| `params` | the `--param` values, or a sensor's or backfill's parameters |
| `automation`, `kind`, `key` | for a run an automation started: its name, `schedule`, `sensor`, `condition` or `backfill`, and the request key |
| `scheduled_at`, `interval` | for a schedule tick: its time and `{"start", "end"}` |
| `partitions` | the partition request as submitted; see [Partition assets](../data/partitions.md) |

A field the context does not hold is `None`, and in a run with no context
`as_dict()` is `{}`. Each field has the JSON type the run stores, the same
value `as_dict()` returns: `scheduled_at` and the `interval` bounds are UTC
instants as strings, such as `"2026-12-03T00:00:00Z"`, and
`datetime.fromisoformat(ctx.scheduled_at)` makes a timezone-aware
`datetime` of one. A run started without `--param` reads
`context.params` as `None`, which the example turns into `"today"`.
`(run, task)` names the task's work in this run across all its attempts,
which makes a good idempotency key for an outside system.

A task that never calls `run_context()` declares nothing and is unaffected.

## A run id belongs to its parameters

The parameters are part of the run's identity. Starting the same run id
with the same parameters continues or reports that run; with other
parameters, or none, it is refused and nothing is written:

```sh
rflow run --target local orders --run-id orders-2026-12-25 --param day=2026-12-31
```

```text title="Standard error, exit status 2"
rflow: DEPLOY_RUN_CONFLICT: the run id names another submission
```

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `DEPLOY_RUN_CONFLICT`, exit `2` | the run id exists with other parameters | choose another run id |
| `RUN_CONTEXT_TOO_LARGE`, exit `2` | the context is larger than 4,096 bytes of JSON | pass a reference, such as a path, instead of the data |
| `context.params` is `None` | the run was started without `--param` | give a default in the task, as the example does |

## Related

- [Lay out a project](../automate/projects.md) and
  [Run flows on a schedule](../automate/schedules.md).
- [Start an external job and wait for it](../run/external-jobs.md): `run`
  and `task` as an idempotency key.
- The [`run_context` reference](../../reference/sdk/tasks.md#run_context), and [`rflow deploy`](../../reference/cli/deploy.md).
- [How a run executes](../../concepts/execution.md).
