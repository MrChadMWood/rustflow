# RustFlow

**Run Python data workflows locally. Keep the work that already finished.**

RustFlow runs your Python functions as tasks and keeps each accepted result in a
database. When a data job has several steps and stops partway, `rflow resume`
finishes it without repeating the steps that already succeeded. Start on one
machine with SQLite, without running a separate orchestration service.

!!! note "Alpha Preview"
    RustFlow is an Alpha Preview for evaluation on x86-64 and ARM64 Linux. Interfaces and
    stored formats can still change. The [roadmap](roadmap.md) says what works
    today and what the first beta adds.

=== "Python"

    ```python title="tasks.py"
    from rflow.local import task

    @task
    def extract():
        return 21

    @task(inputs={"value": "extract"})
    def double(value):
        return value * 2
    ```

    ```sh
    rflow run tasks.py --db run.sqlite
    rflow inspect --db run.sqlite
    ```

=== "YAML"

    In YAML the DAG lives in `dag.yaml`, and `tasks.py` holds plain functions
    without `@task`. Use a new directory, so that this `tasks.py` does not
    replace the Python tab's file.

    ```python title="tasks.py"
    def extract():
        return 21

    def double(value):
        return value * 2
    ```

    ```yaml title="dag.yaml"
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
    rflow run tasks.py --yaml dag.yaml --db yaml-run.sqlite
    rflow inspect --db yaml-run.sqlite
    ```

## Start here

| Step | Page |
| --- | --- |
| Decide whether it fits | [Why RustFlow](learn/why.md) |
| See it beside Dagster, Prefect and Airflow | [Compare with other tools](about/compare.md) |
| Build and install the wheel | [Install](learn/install.md) |
| Learn the words | [Concepts](concepts/index.md) |
| Run, stop and continue a workflow | [Run and continue your first workflow](learn/tutorial/first-flow.md) |
| Fetch public data and write a CSV | [Download World Bank data and write a CSV](learn/examples/world-bank-etl.md) |
| Declare a pipeline and its assets in YAML | [Build an asset pipeline in YAML](learn/examples/yaml-assets.md) |

## Do a specific task

| I want to… | Guide |
| --- | --- |
| Connect tasks and pass Python objects between them | [Write Python tasks](guides/author/tasks.md) |
| Declare the workflow in YAML | [Author a DAG in YAML](guides/author/yaml.md) |
| Give tasks the column names of a table | [Declare asset roles](guides/data/asset-roles.md) |
| Make a task wait for another, or run after a failure | [Control task order](guides/author/order.md) |
| Finish a run that stopped partway | [Resume a run](guides/run/resume.md) |
| Try a task again after a temporary failure | [Retry failed tasks](guides/run/retry.md) |
| Decide what to do with a task whose outcome is unknown | [Resolve a held task](guides/run/held-task.md) |
| Run some tasks again after fixing a problem | [Rerun selected tasks](guides/run/rerun.md) |
| Stop a task or a whole run | [Cancel work](guides/run/cancel.md) |
| Run tasks on several machines with PostgreSQL | [Run workers on a shared deployment](guides/deploy/shared-deployment.md) |
| Keep flows and their settings in one project | [Lay out a project](guides/automate/projects.md) |
| Run a project's flows on a schedule | [Run flows on a schedule](guides/automate/schedules.md) |
| Start runs when new upstream data appears | [Sensors](guides/deploy/shared-deployment.md#sensors) |
| Run a flow over a range of past dates or keys | [Backfill a flow on a deployment](guides/automate/schedules.md#backfill-a-flow-on-a-deployment) |

## Reference

- [Command-line reference](reference/cli/index.md),
  [Python SDK](reference/python-sdk.md), [limits](reference/limits.md),
  [diagnostics](reference/diagnostics.md) and
  [runtime errors](reference/runtime-errors.md)
- [Project file](reference/project-file.md)
- [Project plan file](reference/project-plan.md)
- [Glossary](reference/glossary.md)

## Project

- [Roadmap](roadmap.md)
- [Build and test from source](development/build-and-test.md)
- [Native engine boundaries](architecture/engine.md)
- Architecture decisions: [SDK and integrations](adr/sdk-first.md),
  [Native acceptance and task success](adr/native-acceptance.md),
  [Local and shared deployment profiles](adr/operational-profiles.md),
  [Lifecycle and authority](adr/lifecycle-authority.md),
  [Identity and initial-release format policy](adr/identity-and-compatibility.md)
