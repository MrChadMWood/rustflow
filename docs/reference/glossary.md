# Glossary

Short definitions of the terms the documentation uses. [Concepts](../get-started/concepts.md)
explains how they fit together.

| Term | Meaning |
| --- | --- |
| Accepted result | A task result that RustFlow has verified and committed. It is never replaced; resume, rerun and downstream tasks read it. |
| `after` | A dependency that orders two tasks without passing a value. |
| Artifact root | An existing private directory, given with `--artifact-root`, where RustFlow stores result bytes and encoded Python objects by content. |
| Asset | A named piece of data a task produces, with a key such as `sales:daily/totals` (namespace `sales`, path `daily/totals`). |
| Asset role | A name such as `key` or `valid_from` that an asset maps to one or more of its column names. A task bound to the asset receives an `AssetView` of its roles. See [Declare asset roles](../runbooks/asset-roles.md). |
| Attempt | One execution of a task body in a fresh Python interpreter. A task can have several attempts. |
| Cancel | Mark a task, or a whole run, as cancelled. A cancelled task's late result is not accepted. |
| Catalog | A static, read-only export of runs, tasks, assets, materializations and lineage, served by any static web server. |
| Classified retry, classified failure | A retry that applies only when the task raises `RetryTask` and declares a `retry` policy. That exception is a classified failure; any other exception fails the task. |
| Codec | How a task's result is encoded for storage and passed to other tasks, for example `output_codec="json"`. |
| DAG | Directed acyclic graph: the tasks of one source and their dependencies. |
| Deployment | A PostgreSQL database prepared for RustFlow that workers on several machines share. |
| Diagnostic | A refusal with a stable code, such as `YAML_DUPLICATE_KEY`, reported before or instead of running. The [diagnostics reference](diagnostics.md) lists them. |
| Held attempt | An attempt whose outcome is unknown, for example because its runner was killed. It waits for an operator, who decides with `rflow recovery`, instead of running again. |
| Input | A dependency that passes one task's result to a parameter of another task. |
| Lineage | The record of where data came from: declared, execution (what ran and was accepted) and observed (reported by other tools through OpenLineage). |
| Materialization | A durable record that a producer wrote exact data for one or more assets. Created by `rflow materialize` or by a run that records its assets. |
| Partition | One slice of an asset, such as one day. |
| Placement | Rules that decide which worker may run which task, based on task groups and declared capabilities. |
| Protected operations | Operations whose effects must not repeat without permission, such as a task with a once-only write scope. RustFlow keeps their admission history, and an uncertain attempt stays held until an operator resolves it with `rflow recovery`. |
| Rerun | Run selected tasks again in a new run linked to the original, reusing the accepted results of the tasks not selected. |
| Resume | Continue an existing run after its runner exited. Succeeded tasks do not run again. |
| Retry | Another attempt of a failed task, only when the task opts in with `retry`. |
| Run | One execution of a DAG against a store. A database holds many runs: `rflow run` continues the unfinished run of its source or starts one, `rflow run --new-run` always starts one, `rflow runs list` lists them, and `--run-id` names one. |
| Store | The database that holds run state: a SQLite file or PostgreSQL. |
| Task | One Python function that RustFlow runs, declared with `@task` or in YAML. |
| Worker | A process that claims and runs tasks. `rflow worker` starts one for a shared deployment. |
