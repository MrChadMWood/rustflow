# Concepts

This page explains the words the rest of the documentation uses. The
[glossary](../reference/glossary.md) gives one-line definitions.

The other pages of this section go deeper:
[How a run executes](execution.md),
[Tasks, assets and partitions](tasks-and-assets.md),
[Plans, revisions and runs](plans-and-runs.md),
[The deployment model](deployment-model.md),
[SQLite and PostgreSQL](stores.md),
[What RustFlow guarantees](guarantees.md),
[Loss, holds and recovery](recovery.md),
[Security and trust boundaries](security.md),
[Trade-offs and when not to use RustFlow](trade-offs.md) and
[Performance](performance.md).

## Task

A task is one Python function that RustFlow runs for you. Mark it with
`@task` from `rflow.local`, or name it in a YAML file. A task runs in a fresh
Python interpreter for each attempt, so it must not rely on state from another
task's process.

What the function returns is its result. Any normal return means success,
including `False` and `None`. Raising an exception means failure. A task can
declare how its result is stored (for example `output_codec="json"`), which
tasks it depends on, and whether it may be retried.

=== "Python"

    ```python
    from rflow.local import task

    @task
    def extract():
        return 21

    @task(inputs={"value": "extract"})
    def double(value):
        return value * 2
    ```

=== "YAML"

    ```yaml
    schema_version: 1
    dag_id: example
    producers:
      extract:
        callable: tasks.extract
      double:
        callable: tasks.double
        inputs:
          value: {task: extract, output: result}
    ```

    The YAML file names plain functions in `tasks.py`; they need no decorator.

## DAG

The tasks of one source file and their dependencies form a directed acyclic
graph (DAG). There are two kinds of dependency:

- An **input** passes one task's result to another task's parameter, and makes
  the consumer wait for it.
- An **`after`** dependency only orders two tasks; no value is passed.

The DAG is static: RustFlow reads it from your source without running any task.
`rflow plan` and `rflow list` show it, and `rflow run --check` reports any
refused feature combination before anything runs.

## Run

A run is one execution of a DAG against a store. `rflow run` creates it,
`rflow inspect` reports it, and `rflow resume` continues it after the runner
exits. One database can hold many runs: `rflow run` continues the unfinished
run of the same source, or starts a new one when there is none, and
`rflow runs list` lists them. Within a run:

- each task has one or more **attempts**;
- an attempt whose result is accepted makes the task **succeeded**, and that
  result is never replaced;
- a failed attempt can be **retried** if the task opted in;
- an attempt whose outcome is unknown, for example because the runner was
  killed mid-task, is **held** until you resolve it, unless the task declared it
  is safe to repeat;
- **rerun** runs selected tasks again in a new, linked run, which reuses the
  accepted results of the tasks it does not select;
- **cancel** marks a task, or the whole run, as cancelled. A cancelled task's
  late result is never accepted; RustFlow does not promise that code already
  running stops at once.

## Asset

An asset is a named piece of data that a task produces, such as a table or a
file. Its key has a namespace and a path, written `sales:daily/totals`. Declare
assets on the task that produces them:

```python
@task(assets=["sales:daily/totals"])
def totals():
    return b"total=12\n"
```

`rflow materialize` runs the producer and records a **materialization**: a
durable record that this exact data now exists for that asset. Tasks are what
runs; assets describe the data those runs produce. One producer can write
up to sixteen assets, and an asset can be split into partitions, such as
one per day.

## Lineage

Lineage records where data came from: which task attempt produced a result,
which accepted results it received as inputs, and which assets a
materialization wrote. RustFlow distinguishes three kinds:

- **declared** lineage, from your task and asset declarations;
- **execution** lineage, from what actually ran and was accepted;
- **observed** lineage, from OpenLineage events that other tools report.

`rflow catalog openlineage-engine` exports execution lineage as standard
OpenLineage events.

## Catalog

A catalog is a static, read-only export of runs, tasks, assets,
materializations and lineage. `rflow catalog export-workspace` writes it to a
directory that any static web server can serve. Reading a catalog needs no
running RustFlow process and no access to your workflow code.

![The static catalog listing runs, with one run selected](../screenshots/catalog-run-discovery.png)

## Store backends

RustFlow keeps run state in a database and larger data in an artifact store.

| Store | Holds | Use it for |
| --- | --- | --- |
| SQLite file (`--db PATH`) | Run state and accepted results | Local runs, one machine, one or more workers |
| PostgreSQL (`--postgres`, or a deployment) | The same, shared | Workers on several machines sharing one deployment |
| Artifact root (`--artifact-root PATH`) | Bytes and encoded Python objects | Results too large or too rich to keep inline |
| S3-compatible bucket (`--object-store FILE`) | The same, shared | Object results on PostgreSQL when workers do not share a disk |

Both databases run the same native state machine: each task is claimed on its
own, its result is accepted in one transaction, and no database transaction
stays open while your code runs. Start with SQLite; see
[Create a shared deployment](../guides/deploy/shared-deployment.md) for PostgreSQL.
