# SQLite ordinary preview: named cancellation

`SqliteTaskStore::cancel_local_preview_task` takes an exact task name in an
existing ordinary preview database. It does not initialize storage. The native
SQLite immediate write transaction checks active deployment authority and the
bounded preview rows, including the reserved run, one revision, and ordinary
invocation pins. A different namespace, incompatible rows, or a protected or
write-scoped route is refused rather than passed to general native cancellation.
A missing name in a valid preview returns `NotFound` without changing state.

Name resolution and cancellation use the same transaction. Cancellation and
native claim or result acceptance therefore cannot both win against the same
unchanged task state:

| State at arbitration | Result | Retained state |
| --- | --- | --- |
| Never dispatched (epoch zero) | `CancelledBeforeDispatch` | `Cancelled`, with no attempt or receipt |
| Dispatched or already held | `HeldForRecovery` | `Held`; the old fence cannot accept a new result |
| Explicit retry scheduled, including a retry already due but not claimed | `HeldForRecovery` | `Held`, with the original attempt and retry evidence retained and no further claim |
| Accepted success or failure | `AlreadyAccepted` | The original receipt and outcome remain unchanged |

Repeating the command does not dispatch or create an attempt. Cancellation does
not stop a task process, confirm that external effects ended, release a hold,
grant repeat permission, or cancel a run. Dependencies are not mutated. A queued
descendant still requires predecessor success; the CLI may report it as blocked.
Independent ready tasks remain claimable.

Read-only inspection reports persisted `Cancelled` or `Held` without expiring
claims, creating outcomes, or running task code. SQLite may still use its normal
WAL/SHM coordination files.
