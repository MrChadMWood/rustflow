# PostgreSQL atomic preview plan submission

`PostgresTasks::submit_local_preview_plan` registers one complete
[ordinary preview plan](atomic-preview-plan.md) in an initialized PostgreSQL
preview. The database must have the exact active preview deployment and marker,
no placement policy, and no native invocations (including invocations outside
the preview run). An exact repeat is rejected, not adopted or appended.

The command validates the bounded, topologically ordered plan before writing.
It keeps the placement head stable and takes a transaction-scoped `SHARE ROW
EXCLUSIVE` lock on the native invocation table. The authoritative empty-store
check is a fresh `READ COMMITTED` statement after locking. This serializes
competing initial submissions even when their revisions or task keys differ,
and orders the check against other native invocation writers. The lock allows
plain snapshot reads. Existing individual submission and per-task claim routes
retain their prior behavior; claims do not take the batch lock.

The transaction uses the native single-row pinning logic for each invocation,
including inputs, required-success predecessors and an optional retry policy.
The graph becomes visible together at commit. A failed later insert leaves no
earlier rows. Schema initialization is separate: interruption before submission
can leave an empty initialized store, not a partially registered graph. Use a
fresh store for a new start, or verify the exact retained plan for continuation
after a successful commit. No schema changes are needed for plan submission.

## Live controls

Use separate fresh disposable PostgreSQL 16+ databases over a private Unix
socket. The tests leave the databases populated.

```sh
export RUSTFLOW_TEST_POSTGRES_PREVIEW_PLAN_ROLLBACK='host=/path/to/socket dbname=plan_rollback user=fixture'
export RUSTFLOW_TEST_POSTGRES_PREVIEW_PLAN_RACE='host=/path/to/socket dbname=plan_race user=fixture'
cargo test --locked -p flow-store-postgres --test local_preview_postgres atomic_plan:: -- --ignored
```

The late-insert control fails the final insert after observing the root in the
writer transaction, checks that nothing committed, then submits successfully
and verifies the exact pins. The race control pauses the final insert and
checks that both competing submissions are blocked while a separate read-only
session still sees an empty store. After commit it sees only the complete
winning graph, and both competing submissions reject.
