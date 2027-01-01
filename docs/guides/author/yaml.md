# Author a DAG in YAML
<!-- generated: status yaml -->
<!-- end generated: status yaml -->

You can declare the tasks and their dependencies in a YAML file and keep the
code in plain Python functions with no RustFlow decorators. YAML and Python
workflows run on the same engine and use the same `rflow` commands, with
`--yaml` added.

For a guided example that also records assets, follow the
[YAML asset pipeline tutorial](../../learn/examples/yaml-assets.md).

## Write the two files

Create `tasks.py` with plain functions:

```python
def read_flag():
    return False


def summarize(flag):
    assert flag is False
    return 42
```

Create `dag.yaml`:

```yaml
schema_version: 1
dag_id: example
producers:
  read_flag:
    callable: tasks.read_flag
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
```

Each entry under `producers` is a task. `callable` names a function in the
implementation file. `inputs` maps a parameter of that function to the task
that supplies its value.

## Check, run and inspect

```sh
rflow list tasks.py --yaml dag.yaml
rflow plan tasks.py --yaml dag.yaml --json
rflow run tasks.py --yaml dag.yaml --db run.sqlite
rflow inspect --db run.sqlite
```

`rflow list` and `rflow plan` check both files without importing `tasks.py` or
running anything. `rflow run` runs trusted Python: it is not a sandbox.
`rflow inspect` needs neither file.

From Python, pass `yaml="dag.yaml"`, for example
`rflow.local.run("tasks.py", yaml="dag.yaml", db="run.sqlite")` or
`rflow.local.list_tasks("tasks.py", yaml="dag.yaml")`.

## Order tasks without passing a value

Use `after` when one task must wait for another but does not need its result:

```yaml
  summarize:
    callable: tasks.summarize
    after: [read_flag]
```

Both `inputs` and `after` wait for the parent to succeed. See
[Control task order](order.md) for follow-up tasks that run after a
success or a failure.

## Resume after the runner stops

Use both exact original files to continue the same run:

```sh
rflow resume tasks.py --yaml dag.yaml --db run.sqlite
```

The run is pinned to the bytes of both files, so even a comment change in
`dag.yaml` is refused. Tasks that already succeeded do not run again. See
[Resume a run](../run/resume.md).

## Pass a JSON value between tasks

Declare `output_codec: json` on a task that returns a JSON value, such as a
dictionary or a list:

```yaml
  load:
    callable: tasks.load
    output_codec: json
  count:
    callable: tasks.count
    inputs:
      payload: {task: load, output: result}
```

`count(payload)` receives the decoded value. Values passed this way are stored
as files in a private directory that you name with `--artifact-root`:

```sh
mkdir -m 700 cas
rflow run tasks.py --yaml dag.yaml --db run.sqlite --artifact-root "$PWD/cas"
```

Use the same directory again on `rflow resume`. The default size limit is
16 MiB per value; set another limit with
`output_codec: {id: json, version: 1, max_bytes: 65536}`.

## Retry a task

Add a `retry` policy under a task whose code is safe to repeat:

```yaml
  summarize:
    callable: tasks.summarize
    inputs:
      flag: {task: read_flag, output: result}
    retry: {delay_ms: 250}
```

The function raises `rflow.local.RetryTask` to ask for the retry. See
[Retry failed tasks](../run/retry.md) for how the run waits for the retry.

## Split a large manifest into fragments

A generator can write the tasks as a `fragments` list. Each item holds its own
`producers` map, and tasks can depend on tasks in other fragments:

```yaml
schema_version: 1
dag_id: example
fragments:
  - producers:
      read_flag: {callable: tasks.read_flag}
  - producers:
      summarize:
        callable: tasks.summarize
        inputs:
          flag: {task: read_flag, output: result}
```

Each task name may be declared only once; a repeat is reported as
`YAML_DUPLICATE_KEY` with both locations. A file can hold up to 64 fragments.

## Declare asset roles

A manifest can declare the column roles of an asset in a top-level `assets:`
map and give a task parameter a view of them with `bind:`. See
[Declare asset roles](../data/asset-roles.md).

## Order a task by its previous run

A producer's `order:` and `gate:` take the values `@task(order=...,
gate=...)` takes, and an asset in `assets:` may carry `order:` for every
producer of it:

```yaml
assets:
  sales:daily:
    order: {otherwise: skip}
producers:
  load:
    callable: tasks.load
    assets: [sales:daily]
  publish:
    callable: tasks.publish
    gate: {task: load, is: checked}
```

`rflow plan` and `rflow project show` print the resolved values (see
[Ordered tasks and gates](../../reference/project-file.md#ordered-tasks-and-gates)).
An ordered producer runs from a schedule or a backfill, each run after the
previous position of its stream.

## Reference

- [`rflow run`](../../reference/cli/run.md) and the other commands accept
  `--yaml` where they support it.
- The [diagnostics reference](../../reference/diagnostics.md) lists the YAML
  combinations that are refused today.
