# RustFlow documentation

RustFlow runs Python workflows and keeps task results between invocations.
Use it when a data job has several steps and restarting the whole script
would mean doing completed work again. You can start on one machine with
SQLite, without running a separate orchestration service.

## Start here

[**Run and resume your first workflow**](tutorials/first-workflow.md) — install
the Alpha Preview, read a CSV, stop after saving the rows, and finish the report
in a new runner without rereading the CSV.

[**Download World Bank data and write a CSV**](tutorials/world-bank-etl.md) —
fetch population estimates from a public API, normalize the rows, and write a
local report. Try stopping after the API request and resuming from the saved data.

The Alpha Preview is for evaluation on Linux. The
[current implementation](reference/current-implementation.md) describes the
available routes. The [initial beta scope](architecture/initial-release.md)
describes the work still being delivered.

## Do a specific task

| I want to… | Guide |
| --- | --- |
| Pass structured data from one Python task to another | [Pass Python objects between tasks](runbooks/local-preview.md#pass-a-python-object-between-tasks) |
| Define the workflow in YAML | [Ordinary YAML authoring](runbooks/ordinary-yaml.md) |
| See and control the order of tasks | [Plan a DAG and declare control-only dependencies](runbooks/control-dag.md) |
| Resume pending work after the runner exits | [Resume an ordinary DAG](runbooks/ordinary-resume.md) |
| Handle a classified failure or rerun selected work | [Retry a task](runbooks/ordinary-retry.md) · [Rerun selected tasks](runbooks/ordinary-rerun.md) |
| Cancel work or recover the local database | [Cancel one task](runbooks/ordinary-cancel.md) · [Recover a local database](runbooks/ordinary-recovery.md) |
| Run against a local PostgreSQL database or select eligible workers | [PostgreSQL over a Unix socket](runbooks/postgres-preview.md) · [Configure placement](runbooks/ordinary-placement.md) |
| Run workers on several nodes against one PostgreSQL deployment over TLS | [Shared deployments and workers](runbooks/shared-deployments.md) |
| See how the read-only catalog displays runs and capture evidence | [Static catalog screenshots](screenshots/README.md) |

The [local preview runbook](runbooks/local-preview.md) covers the supported
options and operational limits in more detail.

## Reference and contributing

- [Current implementation and gaps](reference/current-implementation.md)
- [Acceptance and delivery overview](reference/acceptance-overview.md)
- [Build and test from source](development/build-and-test.md)
- [Native engine boundaries](architecture/engine.md)

## Authoritative design detail

| Document | Purpose |
| --- | --- |
| [Revised plan](architecture/r3.2/REVISED-PLAN.md) | Product scope, storage, execution, data semantics and M0–M6 |
| [Protocols](architecture/r3.2/PROTOCOLS.md) | Atomic backend boundaries, recovery, ordering and failure cases |
| [Extract/load case](architecture/r3.2/WORKFLOW-CASE-STUDY.md) | Empty polls, schemas, sparse batches, consumption and manual holds |
| [Worker policies](architecture/r3.2/WORKER-PLACEMENT.md) | Tasks, named groups, compatibility, placement and reassignment |
| [Semantic detail](architecture/r3.2/SEMANTIC-DETAILS.md) | Retained concept refinements under the current-revision reading note |
| [OpenLineage and transforms](architecture/r3.2/OPENLINEAGE-TRANSFORMS.md) | Standards-based interchange and optional transform metadata |
| [Source register](architecture/r3.2/SOURCES.md) | Research grounding supplied with the adopted review |

The review is retained byte-for-byte for provenance. Its “proposed” labels describe
the source review; [the scope](architecture/initial-release.md) records adoption
and the user's initial-release exclusions. Its examples are intended API shapes,
not current commands. Earlier decisions and candidate runbooks are implementation
history and are excluded from the maintained public/retrieval corpus.

## Current architecture decisions

- [SDK and ordinary integrations](adr/sdk-first.md)
- [Native acceptance and task success](adr/native-acceptance.md)
- [Local/shared deployment profiles](adr/operational-profiles.md)
- [Lifecycle and authority](adr/lifecycle-authority.md)
- [Identity and format policy](adr/identity-and-compatibility.md)
