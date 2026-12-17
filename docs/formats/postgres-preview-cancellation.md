# PostgreSQL preview task cancellation

`PostgresTasks::cancel_local_preview_task(name)` selects one exact,
case-sensitive task name in an existing [ordinary local preview](postgres-local-preview.md).
It needs no workflow source or inputs. It checks the active deployment, the
matching preview marker, and the retained ordinary preview pins. It cannot
initialize a database, select another run or revision, or cancel protected work.
An unknown name in a valid preview returns `NotFound` without a write.

The command locks the selected invocation and validates the retained preview
after acquiring that lock, then uses the same native cancellation transition
as exact invocation cancellation. Claim, retry scheduling, completion, and
cancellation arbitrate on that invocation. The result describes committed
native state:

- `CancelledBeforeDispatch`: the task had never been admitted. Reopen shows
  `Cancelled`; the task cannot be claimed.
- `HeldForRecovery`: the task had been admitted. In-flight completion and
  renewal are fenced; a scheduled retry cannot claim. Attempt identity and
  any scheduled-retry timestamps remain intact. Reopen shows `Held`.
- `AlreadyAccepted`: the receipt and outcome remain unchanged.

Cancellation does not signal a worker, prove that its code or effects stopped,
release a hold, or authorize a repeat. It does not cancel descendants or stop
unrelated tasks. A dependent invocation still requires successful predecessor
evidence to claim; the runner projects downstream blocking.

## Run-wide intent

`PostgresTasks::cancel_local_preview_run()` locks the placement head and every
preview invocation in key order. It validates the retained preview after
acquiring those locks. It sets the preview marker's
`local_preview_v1.run_cancel_requested_ms` once, then applies the per-task
transition to each task in the same transaction. Accepted tasks report
`AlreadyAccepted`, never-admitted tasks `CancelledBeforeDispatch`, and
admitted tasks `HeldForRecovery`. The `run_cancellation_immutable` trigger
keeps the intent from being cleared. `required_objects.sql` requires the column, its
`run_cancellation_intent` check and that trigger, so an older preview database
is refused as an unsupported format. `inspect_local_preview` returns the
intent with each task's retained resolution as `run_cancellation`. The command
refuses a database containing invocations outside the listed preview tasks.

## Focused live regression

Use a dedicated empty PostgreSQL 16+ database on a private Unix socket:

```sh
RUSTFLOW_TEST_POSTGRES_PREVIEW_CANCEL='host=/path/to/private/socket port=5432 dbname=cancel_fixture user=fixture' \
  cargo test --locked -p flow-store-postgres --test local_preview_postgres \
    local_preview_named_cancellation_arbitrates_and_reopens -- --ignored --exact
```

The fixture leaves the database populated. The same test binary covers refusal
on a native database without the preview marker and retention of retry evidence
after cancellation; run those tests with separate fresh databases using
`RUSTFLOW_TEST_POSTGRES_PREVIEW_OTHER` and `RUSTFLOW_TEST_POSTGRES_PREVIEW_RETRY`.

`local_preview_run_cancellation_keeps_each_task_winner` creates its own fresh
databases through `RUSTFLOW_TEST_POSTGRES_PREVIEW_RUN_CANCEL`, a maintenance
connection to a disposable Unix-socket server whose role can create databases.
