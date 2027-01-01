# Lay out a project
<!-- generated: status projects triggers limits -->
<!-- end generated: status projects triggers limits -->

A project keeps your flows, their settings and the places they run in one
directory, usually one repository. Use one as soon as a flow should run on a
schedule, on shared workers or on more than one machine.

## Example

A project is a directory with a `rflow_project.yml` file at its root:

```text
shop/
  rflow_project.yml
  flows/
    orders.py          # the flow orders
  config/
    flows.yml          # more settings, merged into rflow_project.yml
```

The smallest project file names the project and one *target*, a place
where the project runs. This target keeps its state in a SQLite file:

```yaml title="rflow_project.yml"
--8<-- "examples/guides/project/rflow_project.yml"
```

Every Python file under `flows/` that declares `@task` functions is a flow,
named by its path with dots: `flows/orders.py` is `orders`, and
`flows/etl/daily.py` would be `etl.daily`. A flow needs no entry in the
project file.

```python title="flows/orders.py"
--8<-- "examples/guides/project/flows/orders.py"
```

```yaml title="config/flows.yml"
--8<-- "examples/guides/project/config/flows.yml"
```

List the flows. Run the command from the project directory or any
directory below it:

```sh
rflow project flows
```

```text title="Output"
orders	python	flows/orders.py	2 tasks
```

`rflow project flows` and `rflow project show` work offline: they open no
database and do not import your flow files. Add `--json` for a stable
document, or `--project DIR` to name the project from elsewhere.

## See every setting in effect

`rflow project show` prints each setting and each task value with its
origin and the file and line it came from:

```sh
rflow project show
```

```text title="Output"
project shop: rflow_project.yml, config/flows.yml
target: local  (explicit, rflow_project.yml:3)
settings:
...
  flows.settings.orders.max-active-runs = 1  (explicit, config/flows.yml:3)
...
  name = "shop"  (explicit, rflow_project.yml:2)
...
  targets.local.namespace = "shop"  (derived, rflow_project.yml:2)
...
flows: 1
  orders (python, flows/orders.py)
    extract (flows/orders.py:5)
...
    load (flows/orders.py:10)
...
      retry = {"backoff": "fixed", "delay_ms": 1000, "jitter": 0.0, "max_delay_ms": null, "max_retries": 2}  (explicit, flows/orders.py:9)
...
```

- `explicit`: you set it, and the source is the file and line.
- `default`: you did not set it, and the source is `builtin`.
- `derived`: computed from something you set, such as the target's
  namespace from the project `name`.

Task values (`loss_policy`, `queue`, `trigger_rule`, `retry`,
`deadline_at_ms`, `attempt_timeout_ms`) are set on the task in code; the
project file never repeats them. `rflow project show --json` prints the same
as one JSON document, and two runs on the same files print the same bytes,
so you can commit it or compare it in review.

## Split the settings into files

Any section can live in a file under `config/`, as `config/flows.yml` does
above. A setting may be defined only once: when two files set the same key,
the command names both places and exits 2.

## Name more targets

Each target is a backend. Pick one with `--target`; `default-target` is used
without it:

```yaml
targets:
  local:
    backend: {sqlite: .rflow/local.db}
  prod:
    backend:
      postgres:
        url: postgresql://rf_shop@db.example:5432/rflow
        schema: shop
        password: {env: RFLOW_PG_PASSWORD}
```

Write passwords as references, `{env: NAME}` or `{file: PATH}`. A password
written into the file or into a URL is refused, and the commands print only
the reference, never its value.

## Keep helper code beside a flow

When a project is applied, each flow file's text is stored with it, and
every task attempt imports that stored copy. A run therefore uses the code
it was applied with, and a worker on another host needs no checkout. Only
the flow file is stored: a helper module beside it, such as
`flows/helpers.py`, is not on the import path. Keep such code in the flow
file, or install it as a package on every worker (`pip install -e .`) and
import it by name. An installed module is read live, so pin its version on
shared workers.

For the same reason a flow's `__file__` names the stored copy a worker
imports, in a directory of the worker's own, and not `flows/orders.py`: a
path built from it does not reach the project's files. A relative path a
task opens is relative to the worker's working directory, which for
`rflow run --target` is the directory you ran the command from. Give a task
the location of the files it reads instead: an absolute path, or a run
parameter (`--param data=/srv/shop/data`, read with
`run_context().params`; see [Read run parameters](../author/run-context.md)).

Python files under `flows/` without tasks are skipped. A YAML file with
`dag_id` and `producers` is a flow named by its `dag_id`; see
[Author a DAG in YAML](../author/yaml.md).

## What can go wrong

Each refusal exits 2 and names the file and line:

| Message | Cause | Do |
| --- | --- | --- |
| `unknown key flow-path` | a misspelt key | Check the [project file reference](../../reference/project-file.md). |
| `... is also defined at config/flows.yml:3; define each key once` | two files set one key | Keep the setting in one file. |
| `flow name ... is also used by ...` | two files give one flow name | Rename one file, or change one `dag_id`. |
| `... holds a password; use password: {file: PATH} or {env: NAME}` | a literal password | Use a reference. |

## Related

- [Plan and apply](plan-apply.md) puts the project on a target.
- [Project file](../../reference/project-file.md) lists every setting and
  its default.
- [7. Make it a project](../../learn/tutorial/project.md) builds a project
  step by step.
