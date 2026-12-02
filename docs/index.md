# RustFlow documentation

RustFlow is being corrected toward its initial release. Revision 3.2 of the
29 November 2026 review is adopted; the runtime still contains older candidate
restrictions. Read [the scope](architecture/initial-release.md) and
[current implementation](reference/current-implementation.md) together.

## Start here

- [Adopted scope and authority](architecture/initial-release.md)
- [Native engine boundaries](architecture/engine.md)
- [Current implementation and gaps](reference/current-implementation.md)
- [Local ordinary-task preview](runbooks/local-preview.md)
- [PostgreSQL over a local Unix socket](runbooks/postgres-preview.md)
- [Resume an ordinary task after a classified failure](runbooks/ordinary-retry.md)
- [Author an ordinary scalar DAG in YAML](runbooks/ordinary-yaml.md)
- [Inspect a static DAG and declare control-only dependencies](runbooks/control-dag.md)
- [Cancel one ordinary preview task](runbooks/ordinary-cancel.md)
- [Resume an ordinary DAG after runner exit](runbooks/ordinary-resume.md)
- [Recover an ordinary local database](runbooks/ordinary-recovery.md)
- [Configure local task placement](runbooks/ordinary-placement.md)
- [Rerun selected ordinary tasks on SQLite](runbooks/ordinary-rerun.md)
- [Acceptance and delivery overview](reference/acceptance-overview.md)
- [Build and test from source](development/build-and-test.md)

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
