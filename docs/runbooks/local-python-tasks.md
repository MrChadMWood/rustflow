# Write Python tasks

A RustFlow workflow is a Python file whose functions are marked as tasks with
`@task`. This guide shows how to connect tasks, pass values and Python objects
between them, and read what happened in each attempt.

If you have not run a workflow yet, start with the
[first workflow tutorial](../tutorials/first-workflow.md).

## Declare tasks and their inputs

```python
from flow_sdk.local import task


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
[Control task order](control-dag.md).

The file may contain imports, function definitions, a docstring and tasks.
RustFlow plans it without importing it, so other module-level code is refused.
Tasks are synchronous functions. Run only code you trust: RustFlow is not a
sandbox.

Without an output codec, tasks pass `None`, `True`, `False` and 64-bit
integers. To pass other values, see
[Pass Python objects](#pass-a-python-object-between-tasks).

## Bind inputs by name

You can name a task without quotes, and let RustFlow match parameters to tasks
with the same name:

```python
from flow_sdk.local import task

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
`@task(infer_inputs=False)`. `flow plan` shows the resolved bindings.

## Run from the command line or from Python

```sh
flow run dag.py --db run.sqlite
flow inspect --db run.sqlite
```

```python
from flow_sdk.local import inspect, run

report = run("dag.py", db="sdk.sqlite", workers=1)
retained = inspect(db="sdk.sqlite")
```

A database can hold many runs: each `flow run` starts a new one. Once it
holds several, name one with `--run-id NAME` on `inspect`, `resume` and
`cancel`; `flow runs list --db run.sqlite` lists them. The report names the
`run` and its `state`, and has a `tasks` object keyed by task name. Each task
has a `state` (`waiting`, `ready`, `running`, `retry_wait`, `succeeded`,
`failed`, `upstream_failed`, `cancelled` or `held`) and, once accepted, a
`value`.

`flow run` exits `0` when every task succeeded, `1` when a task did not, and
`2` when the command is refused. If a task raises an exception, it fails, its
dependents are `upstream_failed` and unrelated tasks still run. A failure does
not undo anything the task already did.

## Pass a Python object between tasks

Choose an output codec on the producer. The consumer receives the decoded
value; the task code does not serialize anything:

```python
from flow_sdk.local import task


@task(output_codec="json")
def produce():
    return {"rows": ["ready", 1.25, False, None]}


@task(inputs={"batch": "produce"})
def count(batch):
    assert batch["rows"][2] is False
    return len(batch["rows"])
```

Values passed this way are stored as files in a private directory that you
name with `--artifact-root`. Use an absolute path, and the same directory on
every later command for the run:

```sh
mkdir -m 700 object-cas
flow run objects.py --db objects.sqlite --artifact-root "$PWD/object-cas"
flow inspect --db objects.sqlite
```

`flow inspect` shows a reference to each stored object, never the decoded
value.

| Codec | Use it for |
| --- | --- |
| `"json"` | Dictionaries with string keys, lists, strings, floats, integers, booleans and `None`. |
| `"pickle"` | Other Python values from code you trust. Decoding a pickle can run code. |
| `{"id": "custom", "module": "project.codec", "version": 1}` | Your own installed codec with `encode(value, file, version)` and `decode(file, version)`. |

Each object can be up to 16 MiB by default. Set `max_bytes` in a descriptor,
for example `{"id": "json", "version": 1, "max_bytes": 65536}`, to change it.

## Read each attempt

`flow inspect --attempts` lists every attempt with its timings:

```sh
flow inspect --attempts --db run.sqlite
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

- [Retry failed tasks](retry.md) that raise `RetryTask`.
- [Resume a run](resume.md) that stopped partway.
- [Author the same workflow in YAML](yaml-dag.md).
- The [Python SDK reference](../reference/python-sdk.md) lists every
  function and option.
