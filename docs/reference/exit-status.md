# Exit statuses

`rflow` commands report their result through the exit status, so that a
scheduler, a CI job or a shell script can act on it without reading the
output.

## `rflow run FILE --db DB` and `rflow resume`

| Exit | Meaning |
| --- | --- |
| `0` | Every task of the run succeeded. |
| `1` | The run did not succeed: a task failed, is held, was cancelled, or is still pending because the command was told to stop early. |
| `2` | The command was refused, or its arguments were wrong. Nothing was started, and standard error names a diagnostic code. |

## `rflow run --target T [FLOW]`

The status covers the run the command started and every run whose tasks
its worker ran.

| Exit | Code on standard error | Meaning |
| --- | --- | --- |
| `0` | | Each run succeeded or is still active, or there was nothing to do. |
| `1` | `RUN_FAILED` | A run failed. |
| `2` | a diagnostic code, such as `PROJECT_NOT_APPLIED` | A usage error or a refusal. Nothing was started. |
| `3` | `RUN_LIMIT_REACHED` | The flow already has as many active runs as it allows, and nothing was started; or the worker was stopped by a second signal. |
| `4` | `RUN_BLOCKED` | No run failed, and a run waits for an operator: a held task, or a paused limit. `rflow recovery list --target T` lists the holds. |
| `5` | `RUN_CANCELLED` | No run failed or is blocked, and a run was cancelled. |

A hold anywhere on the target gives exit `4` until it is resolved, also
for an invocation that touched none of the held run's tasks. A scheduler
therefore reports a hold the next time it runs the command.
[Set up a first project target](../guides/deploy/scheduled-command.md)
and [Run workers on a shared deployment](../guides/deploy/shared-deployment.md#the-single-scheduled-job-command)
describe the command.

## Other commands

| Exit | Meaning |
| --- | --- |
| `0` | The command did what was asked. |
| `1` | The thing asked about is not in the state asked for, for example a run that is not finished. |
| `2` | A usage error or a refusal, with a diagnostic code on standard error. |

## `rflow backfills wait NAME`

| Exit | Code on standard error | Meaning |
| --- | --- | --- |
| `0` | | The backfill finished and every member succeeded. |
| `1` | | The backfill finished and a member failed. |
| `2` | `BACKFILL_NOT_FOUND`, or a usage error | Nothing was done. |
| `3` | | The worker was stopped by a second signal. |
| `4` | `BACKFILL_BLOCKED` | The backfill waits for an operator: a failed member, a pause, or a held task. |
| `5` | `BACKFILL_CANCELLED` | The backfill was cancelled. |
| `6` | `BACKFILL_ACTIVE` | The backfill is still running when the worker stopped, for example because the remaining work belongs to tasks this worker may not take. Run the command again to go on. |

## A closed output pipe

When the reader of standard output goes away, as `head` does in
`rflow runs list --target T | head -n 1`, a command writes nothing more
and ends with exit `141`, the status a shell reports for a process that
`SIGPIPE` stopped. What the command had committed stays committed, and a
run it started is still worked to its end. A failure keeps its own exit
status.

The [diagnostics reference](diagnostics.md) lists the refusal codes, and
[Runtime errors](runtime-errors.md) lists the errors of a task attempt.
