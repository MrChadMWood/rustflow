# RustFlow

**Run Python data workflows locally. Keep the work that already finished.**

RustFlow runs your Python functions as tasks and keeps each accepted result in a
database. When a data job has several steps and stops partway, `flow resume`
finishes it without repeating the steps that already succeeded. Start on one
machine with SQLite, without running a separate orchestration service.

!!! note "Alpha Preview"
    RustFlow is an Alpha Preview for evaluation on x86-64 Linux. Interfaces and
    stored formats can still change. The [roadmap](roadmap.md) says what works
    today and what the first beta adds.

=== "Python"

    ```python
    from flow_sdk.local import task

    @task
    def extract():
        return 21

    @task(inputs={"value": "extract"})
    def double(value):
        return value * 2
    ```

    ```sh
    flow run tasks.py --db run.sqlite
    flow inspect --db run.sqlite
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

    ```sh
    flow run tasks.py --yaml dag.yaml --db run.sqlite
    flow inspect --db run.sqlite
    ```

## Start here

| Step | Page |
| --- | --- |
| Decide whether it fits | [Why RustFlow](get-started/why.md) |
| See it beside Dagster, Prefect and Airflow | [Compare with other tools](compare.md) |
| Build and install the wheel | [Install](get-started/install.md) |
| Learn the words | [Concepts](get-started/concepts.md) |
| Run, stop and resume a workflow | [Run and resume your first workflow](tutorials/first-workflow.md) |
| Fetch public data and write a CSV | [Download World Bank data and write a CSV](tutorials/world-bank-etl.md) |
| Declare a pipeline and its assets in YAML | [Build an asset pipeline in YAML](tutorials/yaml-assets.md) |

## Do a specific task

| I want to… | Guide |
| --- | --- |
| Pass structured data from one Python task to another | [Pass Python objects between tasks](runbooks/local-python-tasks.md#pass-a-python-object-between-tasks) |
| Define the workflow in YAML | [Author a DAG in YAML](runbooks/ordinary-yaml.md) |
| See and control the order of tasks | [Plan a DAG and declare control-only dependencies](runbooks/control-dag.md) |
| Resume pending work after the runner exits | [Resume a DAG](runbooks/ordinary-resume.md) |
| Handle a classified failure or rerun selected work | [Retry a task](runbooks/ordinary-retry.md) · [Rerun selected tasks](runbooks/ordinary-rerun.md) |
| Cancel work or recover the local database | [Cancel one task](runbooks/ordinary-cancel.md) · [Recover a local database](runbooks/ordinary-recovery.md) |
| Run against a local PostgreSQL database or select eligible workers | [PostgreSQL over a Unix socket](runbooks/postgres-preview.md) · [Configure placement](runbooks/ordinary-placement.md) |
| Run workers on several nodes against one PostgreSQL deployment over TLS | [Shared deployments and workers](runbooks/shared-deployments.md) |
| See how the read-only catalog displays runs and capture evidence | [Static catalog screenshots](screenshots/README.md) |

The [local workflow guide](runbooks/local-preview.md) covers the supported
options and operational limits in more detail.

## Reference

- [Command-line reference](reference/cli/index.md),
  [Python SDK](reference/python-sdk.md), [limits](reference/limits.md) and
  [diagnostics](reference/diagnostics.md)
- [Glossary](reference/glossary.md)

## Project

- [Roadmap](roadmap.md)
- [Build and test from source](development/build-and-test.md)
- [Native engine boundaries](architecture/engine.md)
- Architecture decisions: [SDK and integrations](adr/sdk-first.md),
  [native acceptance and task success](adr/native-acceptance.md),
  [local and shared deployment profiles](adr/operational-profiles.md),
  [lifecycle and authority](adr/lifecycle-authority.md),
  [identity and format policy](adr/identity-and-compatibility.md)
