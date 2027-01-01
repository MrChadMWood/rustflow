# Author a DAG in YAML
<!-- generated: status yaml -->
<!-- end generated: status yaml -->

You can declare tasks and their dependencies in a YAML *manifest* and keep
the code in plain Python functions with no RustFlow imports. This suits a
flow that a tool generates, or a team that reviews the structure apart from
the code. YAML and Python flows run on the same engine with the same
commands, with `--yaml` added.

You need an empty directory. For a larger example that records assets,
see [Build an asset pipeline in YAML](../../learn/examples/yaml-assets.md).

## Example

Plain functions in `tasks.py`:

```python title="tasks.py"
--8<-- "examples/guides/yaml/tasks.py"
```

The structure in `dag.yaml`:

```yaml title="dag.yaml"
--8<-- "examples/guides/yaml/dag.yaml"
```

Each entry under `producers` is a task. `callable` names a function of the
implementation file, and `inputs` maps a parameter of that function to the
task that supplies it. `rflow list` checks both files without importing
`tasks.py`:

```sh
rflow list tasks.py --yaml dag.yaml
```

```text title="Output"
DAG: 3 tasks
  publish: after total
  read_orders
  total: orders <- read_orders.result
```

Run it:

```sh
rflow run tasks.py --yaml dag.yaml --db run.sqlite
```

```json title="Output"
{"state": "succeeded", "tasks": {
  "read_orders": {"state": "succeeded", "value": [{"cents": 1250, "id": 1}, {"cents": 400, "id": 2}]},
  "total": {"state": "succeeded", "value": 1650},
  "publish": {"state": "succeeded", "value": null}}}
```

From Python, pass `yaml="dag.yaml"`:
`rflow.local.run("tasks.py", yaml="dag.yaml", db="run.sqlite")`.

## What a producer can declare

A producer takes the options `@task` takes, under the same names: see
[Pass values](values.md) for `inputs` and `outputs`,
[Control task order](order.md) for `after`,
[Run something after success or failure](hooks.md) for `trigger_rule`,
[Retry failed tasks](../run/retry.md) for `retry`,
[Declare assets](../data/assets.md) for `assets` and `checks`, and
[Process days in order](../data/streams.md) for `order` and `gate`. Quote
the retry key `"on"`, which YAML otherwise reads as a boolean. The
[YAML DAG reference](../../reference/yaml-dag.md) lists every field, its
values and its limits.

## Bind inputs by name

Add `infer_inputs: true` at the top level to let a required parameter with
no `inputs` entry take the task of the same name, in any order of
declaration. A producer can set `infer_inputs: false` to opt out. Explicit
bindings win; a named output is never chosen for you. `rflow plan tasks.py
--yaml dag.yaml --json` shows the resolved bindings.

## Resume with the same files

A run is pinned to the bytes of both files. Resume it with the exact
originals: even a comment added to `dag.yaml` makes another plan, which
`rflow resume` refuses:

```sh
echo "# reviewed" >> dag.yaml
rflow resume tasks.py --yaml dag.yaml --db run.sqlite
```

```text title="Standard error, exit status 2"
rflow: ENGINE_RESUME_MISMATCH: no run of this deployment retains this plan revision; resume a run with its exact plan, or submit a new run
```

`rflow run` with the changed file starts a new run of the new plan. See
[Resume a run](../run/resume.md).

## Split a large manifest into fragments

A generator can write the tasks as a `fragments` list. Each item holds its
own `producers` map, and tasks can depend on tasks in other fragments:

```yaml
schema_version: 1
dag_id: orders
fragments:
  - producers:
      read_orders: {callable: tasks.read_orders}
  - producers:
      total:
        callable: tasks.total
        inputs:
          orders: {task: read_orders, output: result}
```

Each task name is declared once, across all the fragments.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `YAML_DUPLICATE_KEY`, exit `2` | a task name is declared twice, in one fragment or in two | rename one; the message gives both locations |
| `ENGINE_RESUME_MISMATCH`, exit `2` | `resume` with a changed manifest or source | resume with the original files, or start a new run |
| `YAML_INVALID_INPUT_PORT`, exit `2` | an `inputs` entry mixes `asset` with `task` or `output` | use one form per entry |

The [diagnostics reference](../../reference/diagnostics.md) lists every
code.

## Related

- [Write Python tasks](tasks.md): the same flow with decorators.
- The [YAML DAG reference](../../reference/yaml-dag.md): every field and limit.
- [`rflow list`](../../reference/cli/list.md), [`rflow plan`](../../reference/cli/plan.md)
  and [`rflow run`](../../reference/cli/run.md).
- [How a run executes](../../concepts/execution.md).
