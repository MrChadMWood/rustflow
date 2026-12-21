# Control task order

A task runs after the tasks it depends on, either because it takes their
results as inputs or because it lists them in `after`. This guide shows both
kinds of dependency, how to check the order before running anything, and how
to add tasks that run after a parent succeeds or fails.

## Declare data and order dependencies

Create `dag.py` in a fresh working directory:

```python
from flow_sdk.local import task


@task
def seed():
    return 41


@task(after=["seed"])
def check_ready():
    return False


@task(inputs={"value": "seed"})
def add_one(value):
    return value + 1


@task(after=["check_ready"], inputs={"param": "add_one"})
def finish(param):
    return param


@task
def independent():
    return None
```

- `inputs` passes a predecessor's result as a keyword argument. `finish`
  receives `param=42`.
- `after` waits for a predecessor without passing its result. `finish` waits
  for `check_ready`, but its `False` return is just a successful result, not a
  condition.
- Both kinds of dependency require the predecessor to succeed. `independent`
  has no dependencies and can run at any time.

You can also write a task's name without quotes, for example
`inputs={"value": seed}`, when the task is defined in the same file.

## Check the order before running

```sh
flow list dag.py
flow plan dag.py
```

`flow list` shows each task and its direct dependencies. `flow plan` prints the
full static declarations as JSON. Neither imports your module, runs a task or
opens a database. Unknown predecessors and cycles are refused at this step.
From Python, use `flow_sdk.local.list_tasks("dag.py")` and
`flow_sdk.local.plan("dag.py")`.

The task list is sorted by name, not by run order. The order comes from the
dependencies.

## Run and inspect

```sh
flow run dag.py --db run.sqlite --workers 2
flow inspect --db run.sqlite
```

If a task fails, the tasks that need its success are reported as `blocked` and
do not run. Independent tasks still finish. Changing a dependency and then
resuming the same run is refused; start a new run instead.

## Run a task after a parent succeeds or fails

Add a follow-up task with a `trigger_rule`:

```python
from flow_sdk.local import task


@task
def load():
    return False


@task(after=["load"], trigger_rule="on_success")
def notify_loaded():
    print("Load succeeded")


@task(after=["load"], trigger_rule="on_failure")
def notify_failed():
    print("Load failed")
```

- A follow-up waits until every parent has a final outcome. A retry that is
  still waiting, a held parent or a parent that never started is not a final
  outcome.
- `on_success` runs when all parents succeeded; `on_failure` runs when at
  least one failed.
- A follow-up whose condition does not match is reported as `not_applicable`
  and does not run.
- A follow-up takes no inputs and has no retry policy of its own. Its own
  failure does not fail the run.

To run a cleanup task after every parent has finished, whether it succeeded or
failed, use `trigger_rule="all_done"`.

## Open a resource for a task

Use `@resource` on a function that returns a context manager, and bind it to
a task with `resources`:

```python
from contextlib import closing
from io import StringIO

from flow_sdk.local import resource, task


@resource
def buffer():
    return closing(StringIO("one\ntwo\n"))


@task(resources={"stream": "buffer"})
def count_rows(stream):
    return len(stream.readlines())
```

The worker opens the resource before the task runs and closes it afterwards,
even if the task raises. Keep credentials out of source code and results.
