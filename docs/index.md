# RustFlow documentation

RustFlow runs Python workflows and keeps task results between invocations.
Use it when a data job has several steps and restarting the whole script
would mean doing completed work again. You can start on one machine with
SQLite, without running a separate orchestration service.

## Start here

New to RustFlow? Read [why RustFlow](get-started/why.md), then
[install](get-started/install.md) it and learn the [concepts](get-started/concepts.md).

[**Run and resume your first workflow**](tutorials/first-workflow.md) — install
the Alpha Preview, read a CSV, stop after saving the rows, and finish the report
in a new runner without rereading the CSV.

[**Download World Bank data and write a CSV**](tutorials/world-bank-etl.md) —
fetch population estimates from a public API, normalize the rows, and write a
local report. Try stopping after the API request and resuming from the saved data.

The Alpha Preview is for evaluation on Linux. The [roadmap](roadmap.md)
says what works today and what the first beta adds.

## Do a specific task

| I want to… | Guide |
| --- | --- |
| Pass structured data from one Python task to another | [Pass Python objects between tasks](runbooks/local-preview.md#pass-a-python-object-between-tasks) |
| Define the workflow in YAML | [Task YAML authoring](runbooks/ordinary-yaml.md) |
| See and control the order of tasks | [Plan a DAG and declare control-only dependencies](runbooks/control-dag.md) |
| Resume pending work after the runner exits | [Resume a DAG](runbooks/ordinary-resume.md) |
| Handle a classified failure or rerun selected work | [Retry a task](runbooks/ordinary-retry.md) · [Rerun selected tasks](runbooks/ordinary-rerun.md) |
| Cancel work or recover the local database | [Cancel one task](runbooks/ordinary-cancel.md) · [Recover a local database](runbooks/ordinary-recovery.md) |
| Run against a local PostgreSQL database or select eligible workers | [PostgreSQL over a Unix socket](runbooks/postgres-preview.md) · [Configure placement](runbooks/ordinary-placement.md) |
| Run workers on several nodes against one PostgreSQL deployment over TLS | [Shared deployments and workers](runbooks/shared-deployments.md) |
| See how the read-only catalog displays runs and capture evidence | [Static catalog screenshots](screenshots/README.md) |

The [local preview runbook](runbooks/local-preview.md) covers the supported
options and operational limits in more detail.

## Reference and contributing

- [Glossary](reference/glossary.md)
- [Roadmap](roadmap.md)
- [Build and test from source](development/build-and-test.md)
- [Native engine boundaries](architecture/engine.md)

## Current architecture decisions

- [SDK and integrations](adr/sdk-first.md)
- [Native acceptance and task success](adr/native-acceptance.md)
- [Local/shared deployment profiles](adr/operational-profiles.md)
- [Lifecycle and authority](adr/lifecycle-authority.md)
- [Identity and format policy](adr/identity-and-compatibility.md)
