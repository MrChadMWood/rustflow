# Set deadlines and budgets

A *deadline* is an instant after which a task may not start or finish, and
a *budget* bounds how long each attempt of a task may run. Use a deadline
for work that is useless when late, such as a report due by a date, and a
budget so that a hung call cannot hold a worker forever.

## Example

`budgets` at module level gives every attempt of every task at most five
seconds. `slow_export` hangs, and `yearly_report` has a deadline that has
already passed:

```python title="orders.py" hl_lines="6 26"
--8<-- "examples/guides/deadlines/orders.py"
```

```sh
rflow run orders.py --db run.sqlite
```

```json title="Output, exit status 1"
{"state": "failed", "counts": {"failed": 2, "succeeded": 2},
 "tasks": {
   "extract": {"state": "succeeded", "attempt_timeout_ms": 5000},
   "total": {"state": "succeeded", "value": 6180},
   "slow_export": {"state": "failed", "failure": "timeout",
                   "failure_message": "flow.Worker: the attempt timeout elapsed"},
   "yearly_report": {"state": "failed", "failure": "deadline", "attempts": 0}
 }}
```

After five seconds the worker stopped `slow_export`'s process, and the
attempt failed with `timeout`. `yearly_report` never started: its deadline
had passed. `extract` and `total` did not depend on either, and succeeded.
The run exits 1, as for any failed task.

## Give a task a deadline

`deadline_at_ms` is an absolute instant, in milliseconds since the Unix
epoch, written as a literal:

```python
@task(deadline_at_ms=1_800_000_000_000)  # 2027-01-15T08:00:00Z
def finish():
    return 42
```

A task that reaches its deadline fails with `"failure": "deadline"`, and the
tasks that need it are `upstream_failed`:

- a task that has not started by the deadline never starts;
- a task still running at the deadline is stopped just before it. As with
  any failure, this does not undo what the task already did;
- a retry that could only start after the deadline is not scheduled, and
  the failure is final at once.

If no runner is active when the deadline passes, `rflow inspect` keeps
showing the task as it was; the next `rflow resume` records the failure.
Resuming never moves a deadline.

## Bound every attempt

`budgets` takes three integer keys, all required, in milliseconds:

| Key | Bounds | Meaning |
| --- | --- | --- |
| `task_ms` | 1,000 to 86,400,000 | Each attempt of every task; past it the task process is stopped and the attempt fails with `timeout`. |
| `exchange_ms` | 1,000 to 60,000 | The lease the worker of `rflow run`, `resume` or `rerun` requests is seven exchanges. |
| `staging_ms` | 10 to six exchanges | Input staging and output publication; they run inside the attempt, under its lease. |

A timeout is not retried by the task's `retry` policy, and the task's
consumers do not run, but an `all_done` join does. `rflow inspect` shows
`task_ms` as each task's `attempt_timeout_ms`. It is part of the plan: a
`rflow resume` of the same run with other budgets is refused with
`ENGINE_RESUME_MISMATCH`. Without `budgets`, an attempt has no timeout.

On a shared deployment, a worker keeps its own lease (`rflow worker
--lease-ms`), and the budgets still bound each attempt.

## What can go wrong

| Message | Cause | Do |
| --- | --- | --- |
| `BUDGETS_INVALID` | a key is missing, not an integer literal, or out of bounds | Give all three keys within the bounds above. |
| `ENGINE_RESUME_MISMATCH` | the source changed since the run started, budgets included | Resume with the source the run started with, or start a new run. |
| `"failure": "timeout"` | an attempt ran longer than `task_ms` | Raise `task_ms`, or make the call return. |
| `"failure": "deadline"` | the deadline passed before the task started or finished | Set a later deadline on the next run. |

A task that declares `loss_policy` cannot also declare `deadline_at_ms`; the
[diagnostics reference](../../reference/diagnostics.md) lists the other
refused combinations.

## Related

- [Retry failed tasks](retry.md) runs a task again after a failure that is
  safe to repeat.
- [Cancel work](cancel.md) stops a task or a run by hand.
- [How a run executes](../../concepts/execution.md) explains attempts and
  leases.
