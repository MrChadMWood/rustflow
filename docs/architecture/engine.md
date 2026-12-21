# Native engine boundaries

The adopted scope (`docs/architecture/initial-release.md`) keeps one native state-transition model.
Several processes can apply it concurrently through SQLite/PostgreSQL commit
boundaries. “One authority” does not mean one process or a lock held for a run.

| Boundary | Responsibility |
| --- | --- |
| `flow-model` | Typed identities, definitions, semantic results and validated records |
| `flow-frontends` and Python SDK | Lower Python/declarative authoring to the common model |
| `flow-core` | Planning, selection, evidence predicates, mappings and readiness |
| `flow-runtime` | Execute compatible work, manage resources/processes and obtain outcomes |
| `flow-store` | Atomic claims, immutable accepted outcomes, retries, holds, trigger progress and read indexes |
| `flow-inspect`, `flow-cli`, `web` | Explain plans/state and provide live/passive/static inspection |

## Completion and effects

Claim commits before dispatch. User code, I/O handlers, network calls and artifact
uploads run outside database transactions. Completion checks the current task
claim and relevant resource generation, then atomically accepts the result bundle,
semantic records and durable events. Routine acceptance is automatic. Explicit
business checks and managed-current-pointer policies apply where declared; they
are not prerequisites for every function.

Task execution success, materialization, completed-empty coverage, logical data
change and consumption have different records. `False` is data unless explicitly
declared as a Boolean check. A generator that later fails cannot accidentally
publish its provisional semantic yields. A multi-asset function remains one task.

Native at-most-one accepted outcome is distinct from exactly-once external work.
Retries, reattachment and reconciliation use actual destination capabilities.
Protected admission/holds survive expiry, new runs and grouping changes; safe
independent work continues. See the r3.2 protocols in `docs/architecture/r3.2/PROTOCOLS.md`.

## Placement, storage and inspection

Group/profile capability policy limits new task admission. Optional task-domain
ownership does not replace individual task claims or revoke a valid completion
on handoff. It adds no worker asset ownership.

Live state/current catalog indexes use SQL. Immutable artifacts use files/S3;
analytical history uses suitable batched Parquet with exact publication manifests.
Static exports pin a coherent database/archive cut. Source annotations, imports,
caches and read models cannot authorize execution or accepted publication.

The current implementation (`docs/reference/current-implementation.md`) still has
older mechanisms. Their replacement is scheduled in the current task catalog;
this architectural page describes the adopted destination.
