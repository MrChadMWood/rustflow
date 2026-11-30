# SQLite ordinary preview retry

Native task SQLite format 44 (`application_id` `0x52465431`, `user_version`
`44`) adds one fixed-delay retry for an explicitly classified ordinary preview
failure. Format 43 and older files are refused by both native open paths;
there is no in-place migration and no inference of a policy or classified
failure from old receipts, held attempts, or lease-loss recovery history.
The [shared retry contract](ordinary-retry.md) defines the caller obligations.

## Submission and classification

- `invocation.retry_delay_ms` is nullable and immutable through native commands.
  `submit_preview_retry` inserts it with the invocation and canonical required-
  success predecessor set under the same immediate transaction. The opt-in
  route is ordinary preview with `LossPolicy::Hold`: no placement declaration,
  protected admission, write scope, or dispatch gate. Generic submission cannot
  replay an opt-in invocation by omitting its policy.
- `verify_preview_retry` compares the exact invocation, predecessor set, policy
  and route in one active-deployment read snapshot. It neither inserts missing
  work nor grants execution. The runner separately verifies the entire reopened
  source and graph before dispatching.
- `record_preview_retry` uses an immediate transaction. It checks the full
  current dispatch fence and unexpired store-clock lease before a fresh write.
  It appends `preview_retry_failure` for epoch 1, records the store-clock failure
  time and checked eligibility time in Unix epoch milliseconds, closes the
  attempt as `retry_failed`, and marks the invocation ready in that transaction.
  The audit row references the original attempt, including its deployment and
  worker, and stores no exception bytes. There is no accepted receipt, bundle,
  or terminal outbox event for this transition.
- An exact recorded-fence replay acknowledges history only, leaving the first
  schedule unchanged even after epoch 2 or terminal acceptance. A different
  or expired fence cannot schedule a fresh retry. On a live valid fence without
  an opt-in or after the retry was used, the command returns `false` without
  writing; the runner may accept the final failure normally. An unclassified
  exception follows ordinary acceptance without using the retry policy.

## Readiness, reopen and restore

The ordinary readiness scan and the immediate fresh-claim transaction both
require the persisted not-before time to have arrived before admitting epoch 2.
Delayed candidates count toward the scan cursor; an empty page with a cursor
does not establish that the sweep is finished. The ordinary claim also checks
the predecessor receipts; they remain the exact accepted successful results
for the same run and revision. There is no worker-slot reservation while waiting.
A preview snapshot projects `RetryWaiting { eligible_at_ms }` for a scheduled
retry until claimed, even when due. `local_preview_has_work` includes future
scheduled retries so the runner can wait rather than report a terminal run.

Reopening the same active SQLite file neither rekindles a lost attempt nor
recomputes eligibility. Both attempts use hold-on-loss. If the first attempt
could not durably classify its failure, or the second claim loses its runner,
lease expiry holds the invocation rather than making it ready again.

The native inactive copy and activation operations validate the classified
attempt linkage, lifecycle and fixed-delay arithmetic before publishing or
activating a copy. They preserve confirmed retry history and its not-before
time, including a schedule that has not yet been claimed. Activation fences
all old live attempts into holds under a new incarnation; an exact historical
retry acknowledgement is not a dispatch grant. These storage invariants do
not expose an installed preview restore/continuation command, and no copy
operation proves an external execution or effect stopped.
