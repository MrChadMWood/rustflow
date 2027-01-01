# Write Python tasks
<!-- generated: status tasks -->

!!! info "Status"

    **Python tasks:** available; a plan that combines it with certain other features or options is refused before anything runs: [`MODULE_CODE_UNSUPPORTED_HERE`](../../reference/diagnostics.md#MODULE_CODE_UNSUPPORTED_HERE).

    [Feature status](../../reference/feature-status.md) lists every feature.

<!-- end generated: status tasks -->

A flow is a Python file whose functions are marked with `@task`. This guide
shows how to connect tasks through their inputs, run the file from the
command line or from Python, and read what each attempt did.

You need RustFlow installed ([Install](../../learn/install.md)) and an empty
directory. If you have not run a flow yet, start with the
[tutorial](../../learn/tutorial/first-flow.md).

## Example

Save this as `orders.py`:

```python title="orders.py"
--8<-- "examples/guides/tasks/orders.py"
```

Run it:

```sh
rflow run orders.py --db orders.sqlite
```

```json title="Output"
{
  "run": "run-…-1",
  "state": "succeeded",
  "tasks": {
    "fee": {"state": "succeeded", "value": 50},
    "read_orders": {"state": "succeeded", "value": [{"cents": 1250, "id": 1}, {"cents": 400, "id": 2}]},
    "total": {"state": "succeeded", "value": "16.00 EUR"}
  }
}
```

`rflow run` exits `0` when the run succeeded: every task finished and none
failed. The report names the
`run`, its `state`, and each task with its `state` and, once accepted, its
`value`.

## Bind an input to the task that supplies it

In `inputs`, each key is a parameter of the function and each value names
the task that supplies it, as a string (`"read_orders"`) or the task itself
(`read_orders`). A task runs after the tasks it takes inputs from. To wait
for a task without taking its value, use `after=["task"]`; see
[Control task order](order.md).

Tasks are synchronous functions. The file may also hold imports, constants,
helpers and classes. RustFlow runs the code you give it and is not a
sandbox: run only code you trust.

## Let parameters find their tasks by name

With `infer_inputs = True` at the top of the module, a parameter with no
binding and no default takes the task of the same name: `fee` above comes
from the task `fee`. A parameter with a default, such as `currency="EUR"`,
keeps its default. A task can opt out with `@task(infer_inputs=False)`.
`rflow list` shows every binding without running anything:

```sh
rflow list orders.py
```

```text title="Output"
DAG: 3 tasks
  fee
  read_orders
  total: fee <- fee.result; orders <- read_orders.result
```

## Run the file with Python

A flow file can run itself. Call `run` (or `resume`, `inspect`, or another
function of `rflow.local`) under `if __name__ == "__main__":` and start the
file with `python`:

```sh
python orders.py
```

```text title="Output"
16.00 EUR
```

Each worker imports the file under its own module name, never as
`__main__`, so the block runs only in your process. `__file__` finds the
file from any directory; a relative `db` and the files your tasks open are
relative to the current directory.

## Start another run

A database holds many runs. `rflow run` and `run()` continue the one
unfinished run of the same source if there is one, and otherwise start a
new run, as `python orders.py` just did. `--run-id` names a run: running the
same name again continues it, or reports it with nothing to do once it has
finished:

```sh
rflow run orders.py --db orders.sqlite --run-id second > /dev/null
rflow runs list --db orders.sqlite
```

```json title="Output"
{"runs": [
  {"run": "run-…-1", "state": "succeeded", "task_count": 3},
  {"run": "run-…-2", "state": "succeeded", "task_count": 3},
  {"run": "second", "state": "succeeded", "task_count": 3}
], "next": null}
```

With several runs in the database, name one with `--run-id` on `inspect`,
`resume` and `cancel`. `--new-run` starts a new run even while one is
unfinished.

## Run from a scheduler

Because of that rule, cron or any other scheduler can repeat one command,
such as `rflow run orders.py --db orders.sqlite`, with no record of what the
previous job did:

| Runs of this source | What `rflow run` does | Exit |
| --- | --- | --- |
| none, or all finished | starts a new run and runs it | `0` if the run is now succeeded, otherwise `1` |
| one unfinished | continues it: succeeded tasks do not run again, held tasks stay held | `0` if the run is now succeeded, otherwise `1` |
| several unfinished | refuses with `ENGINE_RUNS_UNFINISHED` and writes nothing | `2` |

Two jobs that start at once choose the same run, and each attempt is
claimed by one worker. A changed source starts a run of the new code. To run
at most once per period, name the run after it:
`--run-id "orders-$(date +%F)"`. For schedules that RustFlow keeps itself,
see [The one scheduled command](../deploy/scheduled-command.md).

## Read each attempt

`rflow inspect --attempts` lists every attempt of every task, with the
worker, the times it started and ended in milliseconds since the Unix
epoch, CPU time and peak memory:

```sh
rflow inspect --attempts --db orders.sqlite --run-id second
```

```json title="Output"
{"invocations": [
  {"task": "fee", "state": "succeeded", "attempts": [
    {"epoch": 1, "state": "succeeded", "worker": "…", "started_at_ms": "…", "ended_at_ms": "…",
     "report": {"cpu_ms": "…", "peak_rss_bytes": "…", "failure_message": null}}]},
  "…"
]}
```

`epoch` is 1 for the first attempt; `report` holds what the worker
measured, and `failure_message` for a failed attempt.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| A task `failed`, its dependents `upstream_failed`, exit `1` | the task raised an exception | read `failure_message` in `rflow inspect`, fix the code, then [resume](../run/resume.md) or [retry](../run/retry.md) |
| `ENTRY_POINT_UNGUARDED`, exit `2` | the file calls `run` outside `if __name__ == "__main__":` | move the call under the guard |
| `ENGINE_RUNS_UNFINISHED`, exit `2` | several unfinished runs of the same source | name one with `--run-id`; cancel the others |
| `ENGINE_RUN_REQUIRED`, exit `2` | `inspect` of a database with several runs | add `--run-id` |

A failure message is `Type: message`, at most 1,024 bytes, with no
traceback. RustFlow replaces things that look like secrets, such as
passwords, tokens and `Bearer` values, with `[REDACTED]`. This is a
safeguard, not a guarantee: keep secrets out of exception messages.

## Related

- [Pass values and choose a codec](values.md): what a task can return.
- [Author a DAG in YAML](yaml.md): the same flow without decorators.
- [`rflow run`](../../reference/cli/run.md) and the
  [`task` reference](../../reference/sdk/tasks.md#task).
- [How a run executes](../../concepts/execution.md).
