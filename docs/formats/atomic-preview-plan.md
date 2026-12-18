# Atomic local preview plan

This contract covers initial submission and exact-source continuation of one
ordinary preview DAG on SQLite or local PostgreSQL. It applies with or without
an [ordinary retry policy](ordinary-retry.md).

## Submission

The native adapters expose
`submit_local_preview_plan(&mut self, tasks: &[PreviewSubmission<'_>]) -> Result<()>`.
Each entry borrows an `Invocation` and a slice of required-success predecessor
task keys and carries an optional `RetryPolicy`.

`flow_model::preview_submission::validate_preview_plan` rejects malformed plans:

- A plan has 1–100,000 tasks (`MAX_PLAN_TASKS`, the hard ceiling of one
  whole-plan transaction) in topological order; task keys are valid and
  unique. Runners apply a lower configurable limit (default 10,000; see
  [graph size](../runbooks/local-preview.md#graph-size-and-execution-budgets)).
  Each task keeps at most 64 predecessors.
- Invocations have valid immutable pins and `LossPolicy::Hold`. They share a
  run, revision and output contract, and each definition equals that revision.
- Each predecessor list is sorted by task key, without duplicates. Every key
  names a strictly earlier task in the same plan; missing, forward and self
  references are invalid. Independent tasks need not be sorted by key.
- An optional retry policy has a delay from 1 through 60,000 milliseconds.

Each adapter independently verifies the preview namespace and active deployment,
the reserved preview run and scalar output contract, and that the native store
contains no existing invocations. It commits the invocations, edges and optional
retry policies in one native transaction, before workers can claim work from the
plan. No partial graph is durable after rollback. There is no append, duplicate
submission acknowledgement or adoption of retained tasks, even if the request
exactly matches them.

The empty-store test is made after acquiring native write authority, not on an
unlocked reader. On PostgreSQL competing initial submissions must serialize
even when their revisions and task keys do not collide. A reader sees either
zero or all submitted rows; holding the submission lock across user execution
is not part of the contract.

Store initialization and submission are separate. If a crash leaves an
initialized but empty store before submission commits, resume refuses it; use
a new store for a fresh run. If submission committed but acknowledgement was
lost, verify the exact retained plan via resume rather than submitting again.
An incomplete retained graph is not repaired, adopted or migrated.

## Resume

Before registering workers or claiming work, the runner verifies in one
read-only snapshot that
the same source and full graph match the retained tasks, including the task
count, invocation pins, canonical predecessor lists and optional retry policies.
Resume does not rewrite the plan. The normal native readiness and fencing rules
still apply: pending tasks use exact accepted predecessor receipts; accepted
successes and final failures are not rerun, and held work is not reauthorized.
An expired ambiguous dispatch remains governed by hold-on-loss. Independent
ready tasks can progress even when failure or a hold blocks another branch.
Any previously scheduled retry keeps its persisted eligibility time.

Use a dedicated preview store, not one being modified by other native writers.
The verification snapshot does not authorize work added by another writer.
An expired claim may be reported as held before expiry recovery runs; that
report does not attest physical stop or grant another attempt.

This is not a selected rerun, code repair, new-revision reuse, protected recovery
or cross-host continuation contract. Model tests cover structural validation;
transactional and restart guarantees also require adapter and runner tests.
