# Inspect runs and tasks
<!-- generated: status inspect -->

!!! info "Status"

    **Inspect runs and tasks:** available; a plan that combines it with certain other features or options is refused before anything runs: [`ENVIRONMENT_SCOPE`](../../reference/diagnostics.md#ENVIRONMENT_SCOPE).

    [Feature status](../../reference/feature-status.md) lists every feature.

<!-- end generated: status inspect -->

`rflow runs list` and `rflow inspect` read what a deployment recorded: each
run's state, every task's outcome, values and failure, and every attempt.
They need neither your code nor a running service, so use them to find out
what happened, on any host that can reach the deployment.

## Example

Start from a project with a flow whose `extract` fails for one day:

```python title="flows/orders.py"
--8<-- "examples/guides/inspect/flows/orders.py"
```

```yaml title="rflow_project.yml"
--8<-- "examples/guides/inspect/rflow_project.yml"
```

Run it for two days. The second run fails and the command exits `1`:

```sh
rflow run --target prod orders --run-id orders-24 --param day=2026-12-24 --apply > /dev/null 2>&1
rflow run --target prod orders --run-id orders-25 --param day=2026-12-25 > /dev/null
```

```text title="Standard error, exit status 1"
rflow: RUN_FAILED: run orders-25 failed; see `rflow deploy inspect --run-id orders-25 --target prod`
```

## List runs

```sh
rflow runs list --target prod --state failed
```

```json title="Output"
{
  "runs": [
    {"run": "orders-25", "flow": "orders", "state": "failed",
     "context": {"params": {"day": "2026-12-25"}}}
  ],
  "next": null
}
```

| Option | Keeps |
| --- | --- |
| `--state STATE` | runs in one state: `active`, `cancelling`, `blocked`, `cancelled`, `failed`, `succeeded` or `expiring` |
| `--flow NAME` | runs of one flow |
| `--newest` | newest first, by creation time, instead of run-id order |
| `--limit N` | at most N runs a page (256 by default and at most) |
| `--after NEXT` | the page after the one whose `next` you pass |

The options combine. Pages stay stable while runs are created or removed.

## Read one run

```sh
rflow inspect --target prod --run-id orders-25
```

```json title="Output"
{
  "run": "orders-25",
  "state": "failed",
  "counts": {"failed": 1, "upstream_failed": 1},
  "tasks": {
    "extract": {"state": "failed", "attempts": 1, "failure_class": "task",
                "failure_message": "ValueError: no export for 2026-12-25"},
    "load": {"state": "upstream_failed", "attempts": 0}
  }
}
```

Each task shows its state, its attempts, and for a failure its class and
message. `load` never ran: its input failed. A succeeded task also shows
its `value`. `rflow deploy inspect --run-id RUN --target prod` gives the
same report, and also answers a run removed by retention from its
tombstone.

## See every attempt

`--attempts` reads when each attempt started and ended, which worker ran
it, under which lease, and what it reported:

```sh
rflow inspect --target prod --run-id orders-25 --attempts
```

```json title="Output"
{
  "run": {"id": "orders-25", "tasks": 2},
  "invocations": [
    {"task": "extract", "state": "failed",
     "attempts": [{"epoch": 1, "state": "failed", "worker": "…",
                   "started_at_ms": "…", "ended_at_ms": "…", "lease_until_ms": "…",
                   "report": {"cpu_ms": "…", "peak_rss_bytes": "…",
                              "failure_message": "ValueError: no export for 2026-12-25"}}]},
    {"task": "load", "state": "upstream_failed", "attempts": []}
  ],
  "workers": [{"incarnation": "…", "host": "…", "logical_id": "…"}]
}
```

## Ask what needs attention

| Question | Command |
| --- | --- |
| Is anything held for me? | `rflow recovery list --target T` ([Resolve a held task](../run/held-task.md)) |
| Which runs wait for an operator? | `rflow runs list --target T --state blocked` |
| Why does this task not start? | `rflow tasks explain --run-id RUN --task TASK --target T` ([Choose which worker runs a task](../deploy/placement.md)) |
| Who is working? | `rflow workers list --target T` ([Run workers](../deploy/workers.md)) |
| What is the deployment's unfinished work? | `rflow deploy status --target T` |

Outside a project, every command takes `--db PATH` for a SQLite file or
`--postgres` in place of `--target T`. From Python,
`rflow.local.inspect(target="prod")` and `rflow.local.runs(target="prod")`
return the same documents.

??? note "Details"

    - A task's `failure_class` says what ended it, such as `task` when
      the body raised; `failure_message` is the exception's text as the
      project's failure-text setting keeps it.
    - `rflow inspect` without `--run-id` reads the only run of a
      deployment, and with several runs is refused with
      `ENGINE_RUN_REQUIRED`, naming the recent ones.
    - The reports are JSON, so a script can read them.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `ENGINE_RUN_NOT_FOUND` | no run of that id in the deployment | `rflow runs list` for the ids |
| `DEPLOY_NOT_FOUND` | the target has no deployment yet | check `--target` and the project directory |
| `RUN_EXPIRED` when submitting | the run was removed by retention | `rflow deploy inspect` reads its tombstone |

## Related

- [`rflow inspect`](../../reference/cli/inspect.md) and
  [`rflow runs`](../../reference/cli/runs.md)
- [How a run executes](../../concepts/execution.md)
- [Export the catalog and open the UI](catalog.md)
