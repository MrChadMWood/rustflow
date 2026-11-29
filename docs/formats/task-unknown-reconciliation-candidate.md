> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Quiescent admitted task UNKNOWN — gated development contract

## User journey and authority

A controller may die after committing a supervised worker's process exit but
before committing task completion. The genuine validated worker proposal may
have existed only in controller memory. Exit zero cannot reconstruct that
proposal, its scalar value, output set or effect outcome. Ordinary Python/SDK
code cannot resolve the native admission or grant itself publication ownership.

`Store::reconcile_quiescent_task_unknown` uses the existing native owner lock,
content guard and transactional writer. It returns immutable **metadata**, never
an execution-capable Store. Its separate required capability is
`workflow-task-unknown-reconciliation:1`, depending on invocation recovery:1.
It is absent from the shipped manifest; no migration or implicit activation.
The original `QUIESCENT_NEVER_ADMITTED:1` execution authority is unchanged.

This lane requires the original exact explicit version-two workflow request and
a selected authored task. It authenticates the historical execution segment,
admission, worker registration/permission and committed QUIESCENT process receipt
at the frozen evidence cut. The original incarnation/run/task/attempt/task-segment
and admission stay unchanged. No live execution clock is needed; metadata may be
recorded after the invocation deadline without renewing that deadline.

The transaction writes adjacent OWNER_ACQUIRED and
WORKFLOW_TASK_UNKNOWN_RECONCILED facts, the separate `task-unknown:<command>`
metadata projection and workspace header/projection. Two events and actual bytes
are admitted before mutation. The UNKNOWN body exactly reconstructs from native
evidence; reference digests bind the actual immutable fact bodies, not caller
testimony. Its version-one metadata projection is an immutable singleton; overlapping or competing
versions are corrupt. Replay returns the original body without acquiring another
generation. Both replay and passive responses retain query byte bounds.
Projection probes bind name, version and entity key to the existing index;
other projector versions supply no authority to the version-one decoder.

## Meanings deliberately kept separate

- `state: UNKNOWN`, `reason: COMPLETION_PROPOSAL_UNAVAILABLE:1` is **not** a task
  completion, failed Result, cancellation, skip or terminal workflow outcome.
- `local_process: QUIESCENT` describes authenticated committed local exit only.
  `external_effects: UNRESOLVED` grants no remote reconciliation guarantee.
- `reservation: HELD` leaves the original admission ADMITTED. No local capacity
  release, retry, continuation, replacement body or new execution segment follows.
- `execution_authorized: false` is explicit. Existing execution/finalization still
  refuse the held admission; UNKNOWN cannot unblock downstream predicates or
  qualify owned cleanup.

The writer refuses missing/completed admission, unresolved launches, pending
SOURCE/file obligations, other active admissions/workflows, unselected/generated
tasks, request collisions and unsupported policies. It never treats missing bytes
or a lost proposal as permission to rerun an “idempotent” task. A future durable
proposal-retention lane must preserve actual producer evidence and cannot repair
this history retroactively.

`Snapshot::workflow_task_unknown` is passive, cut-bound inspection through native
evidence readers. It resolves no interpreter, credentials or remote service. The
new schema describes only the separately gated fact; original task completion,
workflow outcome and execution-segment grammars remain exact.

## Remaining scope

Native UNKNOWN evidence is useful diagnosis, not complete admitted recovery or
restart-safe cleanup acceptance. Running/uncertain process and remote-effect
reconciliation, generated membership, incomplete SOURCE, retries/backoff,
continuations, broader dynamic operators/triggers, supported platforms and task
exit qualification remain required. No capability is shipped by these development tests.
