# Lay out a project

A project keeps your flows and their configuration in one directory, usually
one repository. One file at the root, `rflow_project.yml`, says where the
flows and the configuration are. `flow project show` then prints every
setting and every task value in effect, and where each one came from: your
file and line, or a built-in default.

Both commands on this page work offline. They open no database, and they do
not import or run your flow files.

## Lay out the directory

```text
sales/
  rflow_project.yml
  flows/
    etl/orders.py          # flow etl.orders
    report.py              # flow report
    pipeline.yaml          # flow summary (its dag_id)
    tasks.py               # the functions pipeline.yaml calls
  config/
    retention.yml          # more settings, merged into the project file
```

The smallest project file is two lines:

```yaml
version: 1
name: sales
```

Flows need no entry in the file. Every Python file under `flows/` that
declares `@task` functions is a flow, named by its path with dots
(`flows/etl/orders.py` is `etl.orders`). Every YAML file with `dag_id` and
`producers` is a flow named by its `dag_id`; see
[Author a DAG in YAML](yaml-dag.md). Python files without tasks, such as
`tasks.py` above, are helpers and are skipped.

Write `flows/etl/orders.py`:

```python
from flow_sdk.local import task


@task
def extract():
    return [1, 2, 3]


@task(inputs={"rows": "extract"}, retry={"delay_ms": 10, "max_retries": 2})
def load(rows):
    return len(rows)
```

## List the flows

Run from the project directory or any directory below it:

```sh
flow project flows
```

```text
etl.orders	python	flows/etl/orders.py	2 tasks
```

Add `--json` for a stable document, or `--project DIR` to name the project
directory.

## Show the effective configuration

```sh
flow project show
```

Each line is one setting: its value, then its origin and source.

```text
  flow-paths = ["flows"]  (default, builtin)
  retention.runs.keep-for = "forever"  (default, builtin)
  ...
  etl.orders (python, flows/etl/orders.py)
    load (flows/etl/orders.py:10)
      loss_policy = "hold"  (default, builtin)
      queue = "default"  (default, builtin)
      trigger_rule = "all_success"  (default, builtin)
      retry = {"backoff": "fixed", "delay_ms": 10, "max_retries": 2}  (explicit, flows/etl/orders.py:9)
```

- `explicit`: you set it; the source is the file and line.
- `default`: you did not set it; the source is `builtin`.
- `derived`: computed from something else you set, such as a target's
  namespace from the project `name`; the source is the line it came from.

Task values (`loss_policy`, `queue`, `trigger_rule`, `retry`,
`deadline_at_ms`, `attempt_timeout_ms`) appear for every task. Set them on the
task as usual; the project file never repeats them.

`flow project show --json` prints the same information as one JSON document.
Two runs on the same files print the same bytes, so you can commit the output
or compare it in review.

## Split the configuration into files

Put any section in a file under `config/`. For example, `config/retention.yml`:

```yaml
retention:
  runs: {keep-for: 90d, keep-last: 50}
```

`flow project show` now reports `retention.runs.keep-for = "90d"` with source
`config/retention.yml:2`. A setting may be defined only once: if two files set
the same key, the command names both places and exits 2.

## Name your targets

A target says where the project runs. Choose one with `--target`:

```yaml
default-target: dev
targets:
  dev:
    backend: {sqlite: .rflow/dev.db}
  prod:
    backend:
      postgres:
        url: postgresql://rf_sales@db.internal:5432/rflow
        schema: sales
        password: {env: RFLOW_PG_PASSWORD}
```

```sh
flow project show --target prod
```

Write passwords and keys as references: `{env: NAME}` or `{file: PATH}`.
The command refuses a password written into the file or into a URL, and it
prints only the reference, never the value of the variable or file.

## Fix a refusal

The command exits 2 and names the file and line:

| Message | Fix |
| --- | --- |
| `unknown key ...` | Check the spelling against the [project file reference](../formats/project-file.md). |
| `... is also defined at ...` | Keep the setting in one file. |
| `flow name ... is also used by ...` | Rename one flow file, or change one `dag_id`. |
| `... holds a password` or `must be a reference` | Use `{env: NAME}` or `{file: PATH}`. |

The [project file reference](../formats/project-file.md) lists every setting
and its default.
