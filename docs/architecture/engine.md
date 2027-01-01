# Native engine boundaries

RustFlow keeps one native state-transition model.
Several processes can apply it concurrently through SQLite/PostgreSQL commit
boundaries. “One authority” does not mean one process or a lock held for a run.

| Boundary | Responsibility |
| --- | --- |
| `flow-model` | Typed identities, definitions, semantic results and validated records |
| `flow-frontends` and Python SDK | Lower Python/declarative authoring to the common model |
| `flow-core` | Pure planning, ticks, partition slices, mappings and evidence predicates |
| `flow-engine` | The one task lifecycle: submission, claims, guards, completion, retries, holds, recovery, automation and partitions, with no SQL |
| `flow-store-api` | Row types, the transactional row interface, read sessions and the schema both SQL backends render |
| `flow-store` `v2`, `flow-store-postgres` `v2` | The SQLite and PostgreSQL backends of that interface |
| `flow-artifacts` | Content-addressed output values and source bundles on a local directory or S3 |
| `flow-runtime` `exec` | The worker loop: execute claimed work, renew leases, obtain outcomes |
| `flow-cli` (`local_preview`), `flow-inspect`, `web` | Commands over the engine, and live/passive/static inspection |

## Static checks and limits

A plan's static checks are one set of bounds, read from the native limits table
(`rflow limits native`): `rflow plan` and `rflow project plan` apply the same
bounds as apply and run, so a plan that passes the static check is not refused
at apply or run for a static reason. A task's predecessors, for example, are
bounded by the engine's `max_edges_per_task` (`task_predecessors`), data inputs
included (`task_inputs`); both refuse with `TASK_PREDECESSORS_LIMIT`, naming the
task, its count and the bound. The exception is a run the PreviewStore route takes
for a reason chosen at run time (an old command form such as `--expect-incarnation`, or a store
the PreviewStore route wrote): it keeps `route_task_inputs`,
which a static check of the file cannot apply. A plan request that does not decode is refused
with `PLAN_MALFORMED` and the decoder's reason, never with a bare refusal.

## Completion and effects

Claim commits before dispatch. A claim looks at ready tasks in bounded transactions
and continues from where each one stopped, so waiting runs, parked waits and
tasks a worker may not run never end the scan early: a worker's idle exit proves
that no task it may run is claimable now. User code, I/O handlers, network calls and artifact
uploads run outside database transactions. Completion checks the current task
claim and relevant resource generation, then atomically accepts the result bundle,
semantic records and durable events. Routine acceptance is automatic. Explicit
business checks and managed-current-pointer policies apply where declared; they
are not prerequisites for every function.

Task execution success, materialization, completed-empty coverage, logical data
change and consumption have different records. `False` is data unless explicitly
declared as a Boolean check. A generator that later fails cannot accidentally
publish its provisional semantic yields. A multi-asset function remains one task.

Retryable error classification happens in the executor, before the engine sees a
failure: the engine retries only the failure classes a policy admits, and the
Python worker reports `retryable` for `RetryTask` and for a raised exception whose
class or a base class the task's `retry` `on` list names. The engine stores that
list with the revision without interpreting it, and the same retry budget and
backoff apply to every classified failure. A lost attempt is never a classified
failure: it follows the loss policy, held by default.

Native at-most-one accepted outcome is distinct from exactly-once external work.
Retries, reattachment and reconciliation use actual destination capabilities.
Protected admission/holds survive expiry, new runs and grouping changes; safe
independent work continues.

## Placement, storage and inspection

Group/profile capability policy limits new task admission. Optional task-domain
ownership does not replace individual task claims or revoke a valid completion
on handoff. It adds no worker asset ownership.

Live state/current catalog indexes use SQL. Immutable artifacts use files/S3;
analytical history uses suitable batched Parquet with exact publication manifests.
Static exports pin a coherent database/archive cut. Source annotations, imports,
caches and read models cannot authorize execution or accepted publication.

The other modules of `flow-store`, `flow-store-postgres` and `flow-runtime` are
an earlier, route-based implementation. It is frozen: a plan reaches it only
while it uses a feature the engine does not run yet, and it is removed as each
feature moves onto the engine. New work goes on the engine.
