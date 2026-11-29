# Core boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-core`.

Core owns deterministic planning, task readiness, selections, evidence predicates,
per-port partition mappings and explanations. Backend commits enforce decisions
that depend on mutable state. Reuse pins exact compatible history; task success
does not create a missing data input. Ordering is independent of concurrency and
worker placement. Support sparse/late inputs and explicit upstream/downstream
closure without adding a second Python scheduler. Scope holds and dependencies
so unrelated safe work remains runnable.

See [worker placement predicates](../worker-policy.md) for the pure task-group
and hard-eligibility API and its proposed claim integration boundary.
