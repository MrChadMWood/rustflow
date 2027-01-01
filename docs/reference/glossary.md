# Glossary

Short definitions of the terms the documentation uses. [Concepts](../concepts/index.md)
explains how they fit together.

| Term | Meaning |
| --- | --- |
| Accepted result | A task result that RustFlow has verified and committed. It is never replaced; resume, rerun and downstream tasks read it. |
| `after` | A dependency that orders two tasks without passing a value. |
| Artifact root | An existing private directory, given with `--artifact-root`, where RustFlow stores result bytes and encoded Python objects by content. |
| Artifact store | Where values too large to keep in the store go: an artifact root, or an S3-compatible bucket that every worker can reach. |
| Asset | A named piece of data a task produces, with a key such as `sales:daily/totals` (namespace `sales`, path `daily/totals`). |
| Asset role | A name such as `key` or `valid_from` that an asset maps to one or more of its column names. A task bound to the asset receives an `AssetView` of its roles. See [Declare asset roles](../guides/data/asset-roles.md). |
| Attempt | One execution of a task body in a fresh Python process. A task can have several attempts; each has its own [state](states.md#attempt-states). |
| Backend profile | A private JSON file that names a deployment's store: a SQLite path, or a PostgreSQL URL and schema. Commands take it with `--backend NAME`. |
| Backfill | A campaign that runs a flow for a range of partitions or schedule times the flow has not run for. |
| Cancel | Mark a task, or a whole run, as cancelled. A cancelled task's late result is not accepted. |
| Catalog | A static, read-only export of runs, tasks, assets, materializations and lineage, served by any static web server. |
| Check | A named verdict a task reports on one of its declared assets, with severity `error` or `warn`. It is recorded with the materialization and never fails the task. |
| Codec | How a task's result is encoded for storage and passed to other tasks, for example `output_codec="json"`. `pickle` and custom codecs need `--trust-codecs`. |
| Consumer port | A task parameter that receives the versions of an asset its consumer has not consumed yet (`ASSET.unconsumed()`). See [Load each new version once](../guides/data/consumers.md). |
| DAG | Directed acyclic graph: the tasks of one source and their dependencies. |
| Deployment | A store prepared with `rflow deploy init`, a SQLite file or one schema of a PostgreSQL database, that a project target or a backend profile names and workers serve. |
| Diagnostic | A refusal with a stable code, such as `YAML_DUPLICATE_KEY`, reported before or instead of running. The [diagnostics reference](diagnostics.md) lists them. |
| Epoch | The number of a task's current attempt. A result that carries an older epoch is refused. |
| Flow | One source file of a project, Python or a YAML DAG, named by its path, such as `etl.orders` for `flows/etl/orders.py`. |
| Held | The state of a task whose outcome RustFlow cannot decide alone, for example because its worker was lost mid-attempt. It waits for a decision with `rflow recovery` instead of running again. [Task and run states](states.md#hold-reasons) lists the reasons. |
| Hook | A task with `trigger_rule="on_success"` or `"on_failure"`, which runs after its `after` tasks end, if they all succeeded or if any failed. |
| Incarnation | One process of a worker, with its own id. A worker slot (`--logical-id`) has at most one live incarnation. |
| Input | A dependency that passes one task's result to a parameter of another task. |
| Lease | The time until which a worker owns a running attempt. The worker renews it; when it ends unrenewed, the attempt is lost. |
| Limit | A named bound, declared in the project, on how many tasks run at once or how fast they start. |
| Lineage | The record of where data came from: declared, execution (what ran and was accepted) and observed (reported by other tools through OpenLineage). |
| Loss policy | What happens to a lost attempt: held by default, or run again with `loss_policy="retry_safe"`. |
| Materialization | A durable record that a producer wrote exact data for one or more assets. Created by `rflow materialize` or by a run that records its assets. |
| Once scope | The asset, or partition of one, that a task with `once=` may write at most once. A failure after its body started is held. |
| Partition | One slice of an asset, such as one day, named by a key. |
| Partition domain | The set of keys an asset is split by: hourly, daily, weekly, monthly, static, dynamic or a combination. See [Partition assets](../guides/data/partitions.md). |
| Placement | The rules that decide which worker may claim which task: required capabilities, allow and exclude lists, routes to worker slots or pools, and queues. |
| Plan | The static description of a flow, read from its source without running it: tasks, inputs and settings. |
| Project | A directory with an `rflow_project.yml` file that names flows, targets and their settings. `rflow project apply` applies it to a target. |
| Recovery evaluator | A function declared with `@recovery` that a worker runs once per matching held task; it returns one of the actions an operator has, or no action. |
| Rerun | Run selected tasks again in a new run linked to the original, reusing the accepted results of the tasks not selected. |
| Resume | Continue an existing run after its runner exited. Succeeded tasks do not run again. |
| Retry | Another attempt of a failed task, only when the task declares a `retry` policy. `RetryTask` is always retried; the policy's `on` list names other exceptions to retry. |
| Revision | The digest of a plan's source. A run keeps the revision it started with. |
| Run | One execution of a DAG against a store. A database holds many runs: `rflow run` continues the unfinished run of its source or starts one, `rflow run --new-run` always starts one, `rflow runs list` lists them, and `--run-id` names one. [Task and run states](states.md) lists their states. |
| Schedule | A project setting that starts a run of a flow at each tick of a `cron` expression or an `every` interval. See [Run flows on a schedule](../guides/automate/schedules.md). |
| Sensor | A function declared with `@sensor` that a worker runs about every `every` to look for new work; it returns run requests and a new cursor. |
| Source | What a capturing task polls, declared as a parameter default with `source("NAME")`. Each poll returns a batch of what it read, or nothing new, and leaves a cursor for the next. |
| Store | The database that holds run state: a SQLite file, or one schema of a PostgreSQL database. |
| Target | A named deployment in the project file, such as `dev` or `prod`. |
| Task | One Python function that RustFlow runs, declared with `@task` or in YAML. |
| Trigger | A project rule that starts a flow's run when a condition becomes true, such as another flow's run succeeding. |
| Worker | A process that claims and runs tasks. `rflow run` is a worker that exits when its work is done; `rflow worker` is one that stays. |
