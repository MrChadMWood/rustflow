# Acceptance and delivery overview

The [adopted scope](../architecture/initial-release.md) is implemented through
M1–M6. M0 is the completed documentation/authority correction, not a new blocking
project. The current static catalogs are `contracts/work-items.json` and
`contracts/acceptance.json`; progress belongs to the explicit workspace ledger.

| Milestone | Deliverable |
| --- | --- |
| M1 | Native identities/atomic commands, SQLite/PostgreSQL, durable references and worker group eligibility |
| M2 | Ordinary installation, mixed DAG/CLI/SDK journey and durable RetryPolicy |
| M3 | Protected admission, public recovery/resume/selection, remote continuation and inactive restore |
| M4 | Per-binding partitions, semantic results, schemas/consumption, ordering, automation and backfill |
| M5 | Standard lineage, current catalog, safe Parquet history and coherent static export |
| M6 | Optional owned task domains and measured/platform-qualified behavior |

Use the plan's [user journeys](../architecture/r3.2/REVISED-PLAN.md),
[protocol failure matrix](../architecture/r3.2/PROTOCOLS.md),
[extract/load cases](../architecture/r3.2/WORKFLOW-CASE-STUDY.md), and
[WP01–WP18](../architecture/r3.2/WORKER-PLACEMENT.md). The concept matrix records
all 142 supplied entries without implying every historical class must be cloned.
Source case families may overlap; joined references do not create duplicate
implementation or evidence obligations.

Every case in the new catalog is a specification until an actual test/run and
result is recorded for the implemented source. Tests for tooling validate only
tooling. Existing tests can be reused where they exercise the new contract;
old PASS/DONE statuses are not carried forward. Format migration and old-reader
qualification are excluded for the initial release, while restore/fencing and
reference integrity remain in the restore journey.

`R32-M1-01` established the native claim foundation. Basic task-group capability selection
belongs in M1/M2, before optional owned-domain optimization in M6. Work on stable,
independent boundaries can proceed in parallel. Finish useful working slices;
do not turn the acceptance matrix into a new paperwork hierarchy.
