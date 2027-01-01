# Write Python tasks
<!-- generated: status tasks -->

!!! info "Status"

    **Python tasks:** available; a plan that combines it with certain other features or options is refused before anything runs: [`MODULE_CODE_UNSUPPORTED_HERE`](../../reference/diagnostics.md#MODULE_CODE_UNSUPPORTED_HERE).

    [Feature status](../../reference/feature-status.md) lists every feature.

<!-- end generated: status tasks -->

A RustFlow workflow is a Python file whose functions are marked as tasks with
`@task`. This guide shows how to connect tasks, pass values and Python objects
between them, and read what happened in each attempt.

If you have not run a workflow yet, start with the
[first workflow tutorial](../../learn/tutorial/first-flow.md).

## Declare tasks and their inputs

```python
from rflow.local import task


@task
def extract():
    return 21


@task(inputs={"value": "extract"})
def double(value):
    return value * 2
```

In `inputs`, each key is a parameter of the function and each value names the
task that supplies it. A task runs after the tasks it takes inputs from. Use
`after=["task"]` to wait for a task without taking its result; see
[Control task order](order.md).

The file may contain imports, constants, helper functions, classes and tasks.
Tasks are synchronous functions. Run only code you trust: RustFlow is not a
sandbox.

Tasks can pass most Python values: numbers, strings, bytes, containers,
dates and times, dataclasses, NumPy arrays and more. See
[Pass values and store them](values.md).

## Bind inputs by name

You can name a task without quotes, and let RustFlow match parameters to tasks
with the same name:

```python
from rflow.local import task

infer_inputs = True


@task
def produce():
    return 41


@task
def offset():
    return 1


@task(inputs={"value": produce})
def consume(value, offset, scaling=1):
    return (value + offset) * scaling
```

Here `value` is bound explicitly and `offset` is matched by name. A parameter
with a default, such as `scaling=1`, keeps its default. Inference is off unless
the module sets `infer_inputs = True`; a task can override it with
`@task(infer_inputs=False)`. `rflow plan` shows the resolved bindings.

## Run from the command line or from Python

```sh
rflow run dag.py --db run.sqlite
rflow inspect --db run.sqlite
```

```python
from rflow.local import inspect, run

report = run("dag.py", db="sdk.sqlite", workers=1)
retained = inspect(db="sdk.sqlite")
```

A workflow file can also run itself. Import `run` (or `resume`, `inspect` or
another function of `rflow.local`) next to `task`, call it under
`if __name__ == "__main__":`, and start the file with `python dag.py`:

```python
from rflow.local import run, task


@task
def extract():
    return 21


if __name__ == "__main__":
    print(run(__file__, db="run.sqlite")["tasks"]["extract"]["value"])
```

RustFlow plans the file without running that block, and each worker imports
the file under its own module name, never as `__main__`, so the block runs
only in your process. A call to `run` outside the block is refused with
`ENTRY_POINT_UNGUARDED`, because every worker that imports the file would run
it again. `__file__` finds the file from any directory; a relative `db` and
the files your tasks open are relative to the current directory.

A database can hold many runs. `rflow run` continues the one unfinished run
of the same source if there is one and otherwise starts a new run (see
[Run from a scheduler](#run-from-a-scheduler)); `rflow run --new-run` always
starts one. Once the database holds several runs, name one with
`--run-id NAME` on `inspect`, `resume` and `cancel`;
`rflow runs list --db run.sqlite` lists them. The report names the
`run` and its `state`, and has a `tasks` object keyed by task name. Each task
has a `state` (`waiting`, `ready`, `running`, `retry_wait`, `succeeded`,
`failed`, `upstream_failed`, `cancelled` or `held`) and, once accepted, a
`value`.

`rflow run` exits `0` when every task succeeded, `1` when a task did not, and
`2` when the command is refused. If a task raises an exception, it fails, its
dependents are `upstream_failed` and unrelated tasks still run. A failure does
not undo anything the task already did.

## Run from a scheduler

A scheduled job (cron, a CI schedule, a cloud scheduler starting a batch
job) can repeat one `rflow run` command; it needs no record of what the
previous job did. For schedules that RustFlow evaluates itself, declare them
in a [project](../automate/projects.md) (`schedules:`, see the
[project file](../../reference/project-file.md)) and run them with
`rflow run --target T` or a long-running `rflow worker`; see
[The single scheduled-job command](../deploy/shared-deployment.md#the-single-scheduled-job-command).
For one file on a local database:

```text
*/30 * * * *  cd /srv/orders && rflow run orders.py --db orders.sqlite
```

`python orders.py`, where the file calls `run(__file__, ...)`, behaves the
same way. Each time, the command looks at the runs of this exact source in
the database:

| Runs of this source | What `rflow run` does | Exit |
| --- | --- | --- |
| None, or all finished (succeeded, failed or cancelled) | Starts a new run and runs it | `0` if every task succeeded, otherwise `1` |
| One unfinished | Continues it: tasks that succeeded do not run again, ready tasks run, held tasks stay held | `0` if the run is now succeeded, otherwise `1` |
| Several unfinished | Refuses with `ENGINE_RUNS_UNFINISHED`, names them, writes nothing | `2` |

A run is unfinished while it has work left that a runner could move or that
waits on you: waiting, ready, running, deferred, retrying or
[held](../run/held-task.md) tasks. A run you cancelled, and a run whose failures have
settled, are finished. When the command continues a run, or a continued run
has nothing a runner can move (for example only a held task), it says so in
one line on standard error, such as
`rflow: continued unfinished run run-9afdd3a9cfe0504b-1 (now succeeded)`.
The report on standard output is the run report that `rflow inspect` prints.

- **A held task keeps the run unfinished.** Every scheduled job then continues
  that run, reports it as `blocked` and exits `1`; it does not start a new run
  around the hold. [Resolve the held task](../run/held-task.md) to move on.
- **Overlapping jobs are safe.** Two jobs that start at once choose the same
  run: one admits it and the other joins it, and each task attempt is claimed
  by one worker only.
- **A changed source starts a new run.** A run keeps the exact source it was
  admitted with, so after a deployment of new code the next job starts a run of
  the new code. An unfinished run of the old code stays as it is; continue it
  with the old source and `--run-id`, or cancel it with
  `rflow cancel --run --run-id RUN`.
- **Several unfinished runs need a decision.** They arise only from
  `--new-run` or from runs named with `--run-id`. Continue one with
  `--run-id RUN` and cancel the others.
- **One run per period.** To run at most once per period, name the run
  after it, for example `rflow run orders.py --db orders.sqlite --run-id
  "orders-$(date +%F)"`. Repeating the command in the same period continues
  that run, or reports it with nothing to do once it has finished.

On PostgreSQL, use `--postgres` in place of `--db orders.sqlite`; jobs on
different machines share the deployment in the same way. A project's
[`schedules:` section](../automate/schedules.md) runs flows on a calendar without an
outside scheduler.

## Pass a Python object between tasks

The consumer receives the decoded value; the task code does not serialize
anything:

```python
from rflow.local import task


@task
def produce():
    return {"rows": ["ready", 1.25, False, None], "at": (2026, 12)}


@task(inputs={"batch": "produce"})
def count(batch):
    assert batch["rows"][2] is False and batch["at"] == (2026, 12)
    return len(batch["rows"])
```

A value larger than 16 KiB needs an artifact store. Name a private directory
with `--artifact-root`, using an absolute path, and the same directory on
every later command for the run:

```sh
mkdir -m 700 values
rflow run objects.py --db objects.sqlite --artifact-root "$PWD/values"
rflow inspect --db objects.sqlite
```

[Pass values and store them](values.md) covers codecs, several
outputs per task, S3 stores and what `rflow inspect` shows.

## Read each attempt

`rflow inspect --attempts` lists every attempt with its timings:

```sh
rflow inspect --attempts --db run.sqlite
```

The report lists each task with its attempts. Each attempt has its `epoch`
(1 for the first attempt), `state`, worker, and the times it started and
ended, in milliseconds since the Unix epoch. `report` holds what the worker
measured: when the body started and finished, CPU time, peak memory and, for a
failed attempt, `failure_message`. With several runs in the database, add
`--run-id NAME`.

A failure message is `Type: message`, at most 1,024 bytes, with no traceback.
RustFlow replaces things that look like secrets, such as passwords, tokens and
`Bearer` values, with `[REDACTED]`. This is a safeguard, not a guarantee, so
keep secrets out of exception messages.

## Next steps

- [Retry failed tasks](../run/retry.md) that raise `RetryTask`.
- [Resume a run](../run/resume.md) that stopped partway.
- [Author the same workflow in YAML](yaml.md).
- The [Python SDK reference](../../reference/sdk/index.md) lists every
  function and option.
