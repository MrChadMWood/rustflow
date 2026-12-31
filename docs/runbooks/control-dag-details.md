# Preview and run a static DAG with control dependencies

Use the composed Linux CPython preview wheel with control-edge support. This
walkthrough uses a fresh SQLite file. For a dedicated local PostgreSQL database
over a Unix socket, follow the [connection setup](postgres-preview.md#install-run-and-inspect)
and replace `--db run.sqlite` with `--postgres` on `run`, `resume`, and `inspect`.
`list` and `plan` need neither backend.

## Define the diamond

Create `dag.py` in a fresh working directory:

```python
from pathlib import Path

from rflow.local import RetryTask, task


@task
def seed():
    return 41


@task(after=["seed"], retry={"delay_ms": 250})
def control_task():
    if not Path("ready").exists():
        raise RetryTask()
    return False


@task(inputs={"value": "seed"})
def data_task(value):
    return value + 1


@task(after=["control_task"], inputs={"param": "data_task"})
def finish(param):
    return param


@task
def independent():
    return None
```

`finish` needs successful completion of **both** branches. The `after` list
names required-success predecessors whose results are not passed as arguments.
`inputs` also requires success, and it injects the named upstream results as
keyword arguments. `finish` receives just `param=42`; the control task's `False`
is a successful return value, not a predicate. You may list a task in
both `after` and `inputs`; only `inputs` supplies an argument. `independent` has
no dependency on the diamond.

## Inspect the source before running it

```sh
rflow list dag.py
rflow list dag.py --json
```

Use `list` to find exact task names and their direct dependencies. The text
summary shows input bindings as `parameter <- task.result`, ordering edges as
`after`, and any non-default trigger such as `all_done`. JSON and
`rflow.local.list_tasks("dag.py")` return the same version-1 structure:
`{"version": 1, "tasks": [...]}`. Each row contains `name`, `inputs` (a mapping
from parameter to upstream task), `after` (a list), and `trigger_rule`
(`all_success` by default). Tasks with resource bindings also list `resources`.
Empty inputs and `after` are explicit. Tasks,
input parameters, and `after` predecessors are sorted lexically, not by run
order. These names can be used with `rerun --task` where that route supports
the original run and plan.

Listing uses the same static validation as `plan`. It does not import or run
the source, start a worker, or open or create a store. The listing is not a
run request, a worker eligibility check, or a listing of stored runs. For the
full static declarations, including retry settings, use:

```sh
rflow plan dag.py
```

The equivalent SDK call is `rflow.local.plan("dag.py")`. Both return the
same version-1 plan (the CLI prints JSON; the SDK returns a Python dictionary):

```json
{
  "version": 1,
  "tasks": [
    {"name": "control_task", "inputs": {}, "after": ["seed"], "retry": {"delay_ms": 250}},
    {"name": "data_task", "inputs": {"value": "seed"}},
    {"name": "finish", "inputs": {"param": "data_task"}, "after": ["control_task"]},
    {"name": "independent", "inputs": {}},
    {"name": "seed", "inputs": {}}
  ]
}
```

Task names and each `after` list are sorted lexically; the list is not a
schedule. `after` and `retry` are omitted when absent. The plan contains no
source text or source path. Planning validates the supported static declarations
without importing the module, dispatching tasks, starting the native engine, or
opening a store. Unknown predecessors and cycles (including cycles formed by
mixing `inputs` and `after`) are refused before effects. A valid plan does not
guarantee a successful run: tasks still execute trusted Python at runtime.

## Run and resume the original DAG

With no `ready` file and a fresh store:

```sh
rflow run dag.py --db run.sqlite --workers 2
rflow inspect --db run.sqlite
```

The run exits `1`: `control_task` has a classified failure and is `retry_waiting`
with `eligible_at_ms`; `finish` is still `pending`. The data branch and
independent task can succeed while the control task waits. Once the reported
eligibility time arrives, create `ready` and resume:

```sh
touch ready
rflow resume dag.py --db run.sqlite --workers 2
rflow inspect --db run.sqlite
```

Resume requires the original source bytes and the same store. Removing or
changing a control edge is refused, even if the edited source is a valid plan.
With the original source, `control_task` succeeds, then `finish` succeeds with
`42`; previously accepted tasks do not rerun. If instead `ready` is still
absent at the eligible retry, the one retry is exhausted: the control task
reports `failed` and `finish` reports `blocked` without executing. Raise
`RetryTask` only if repeating the task is safe; see [retry](retry-details.md).

This preview supports static all-success dependencies, not tolerant joins,
dynamic expansion, task-group selection, or arbitrary reprocessing.

## Run a follow-up after accepted parent outcomes

On unconfigured scalar SQLite or dedicated Unix-socket PostgreSQL, add a
regular Python task for each outcome you want to handle:

```python
from rflow.local import task


@task
def load():
    return False


@task
def verify():
    return None


@task(after=["load", "verify"], trigger_rule="on_success")
def notify_loaded():
    print("Load succeeded")
    return None


@task(after=["load", "verify"], trigger_rule="on_failure")
def notify_failed():
    print("Load failed")
    return None
```

Each hook names one or more `after` parents. Hooks are control-only, with no inputs, asset
declarations, or retry policy of their own. On SQLite, the same declaration
can be written [in YAML](yaml-dag-details.md#run-a-follow-up).

`False` and `None` are successful parent returns. A hook runs on the execution
engine like any task, on SQLite and PostgreSQL, beside asset tasks too. Every
parent must have a committed outcome before a hook is decided: a success hook
runs when all parents succeeded, a failure hook when at least one failed or
was `upstream_failed`. Waiting to retry, being held, or not having started yet
is not an outcome. After `rflow resume` the engine reuses committed results,
and does not repeat accepted bodies. A lost attempt is subject to the task's
loss policy, not an exactly-once guarantee for external effects.

A hook whose condition does not match is `skipped`, with no attempt. Its
`trigger_rule` in `rflow inspect` is `on_success` or `on_failure`. A hook's
own failure is its own history: it does not fail the run, does not change the
run's state in `rflow runs list` and does not change the exit status of
`rflow run`. To make a successful hook a required postcondition, have a task
depend on it with `after`; that task is `upstream_failed` if the hook fails,
which fails the run, and `skipped` if the hook does not apply.

## Bind a resource to a Python task

Use `@resource` on a top-level factory that returns a synchronous context
manager. A factory's required parameters refer to other factories by name.
Use `resources` on `@task` to bind the resulting handles; DATA inputs still
come from accepted upstream results in `inputs`.
Nonsecret factory settings use keyword-only defaults annotated as `bool`,
`int`, or `str`. For example, `def buffer(*, lines: int = 2):` initializes
an integer setting instead of depending on a `lines` resource. The planner
checks the literal types and bounds without running the factory. The exact
definition pins the defaults; changing one requires a fresh run.

```python
from contextlib import closing
from io import StringIO

from rflow.local import resource, task


@resource
def buffer():
    return closing(StringIO("one\ntwo\n"))


@task(resources={"stream": "buffer"})
def count_rows(stream):
    return len(stream.readlines())
```

Planning and listing validate the resource graph without opening anything.
The worker opens dependencies before dependents, opens a shared factory only
once per attempt, and closes opened handles in reverse order. Setup failure
skips the task body. Cleanup runs even after an exception and must succeed
before a return can be accepted. Setup and cleanup failures do not request a
retry, even if a provider raises `RetryTask`. An interrupted worker can lose
cleanup; native recovery still classifies its attempt under the task's
existing loss policy.

Resource handles are local to the attempt. Return values that remain
valid after cleanup. The graph pins the factory names and source. Keep
credentials out of source and returned values; a worker does not
inherit the submitter's environment. Exact resume of an accepted task does
not reopen its resources. A Python producer or consumer in a supported named
output graph can bind resources. Cleanup must succeed before encoding the
producer's returned values, so a failed cleanup cannot publish a partial
bundle or release a consumer. The execution engine's worker opens and closes
a task's resources in the body's own process, on SQLite and PostgreSQL. A
failed task's `failure_class` in `rflow inspect` is `resource_setup`,
`resource_cleanup` or `resource_setup_and_cleanup`, with no message.
A task that defers (`deferral="checkpoint_v1"`) opens its resources around
each segment of its body and closes them before the deferral ends the
attempt; a continuation opens them again. YAML resource declarations,
process-scoped resources, and asset plans with resources are not supported.
