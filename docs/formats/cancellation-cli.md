# Ordinary task cancellation CLI

```sh
rflow cancel TASK (--db PATH | --postgres)
```

Select an existing ordinary preview database, using the same backend as the
original run. With `--postgres`, the native engine reads `RUSTFLOW_POSTGRES_DSN`
from the environment; do not pass the DSN on the command line. `TASK` is the exact,
case-sensitive task name in that database. Cancel does not take or load a source
file, start a task, or cancel a whole run.

On exit `0`, stdout contains one native JSON acknowledgement and a newline:

```json
{"version":1,"task":"publish","disposition":"held"}
```

| `disposition` | Meaning |
| --- | --- |
| `cancelled_before_dispatch` | Pending work was prevented from dispatching. For a scheduled retry, this prevents the retry dispatch, not the earlier attempt. |
| `held` | Native coordination preserves a hold and cannot accept the fenced attempt's late return. The task body may still be running or have produced external effects. |
| `already_accepted` | The outcome was already accepted and remains unchanged. |

Native arbitration decides the race with dispatch or acceptance. Independent
tasks can continue; tasks that require a cancelled or held task's success do
not become eligible on account of cancellation. The command does not stop a
process, resolve or release a hold, authorize a repeat, or undo external effects.

Exit `2` means no successful acknowledgement was reported (for example, invalid
arguments, an unknown task, or a native failure). A missing acknowledgement does
not prove that the cancellation failed to commit. Use `rflow inspect` with the
same backend to read retained state: pre-dispatch cancellation appears as
`cancelled`, while a recovery hold appears as `held`. Inspection does not rerun
work or prove that a process stopped. Do not use an absent acknowledgement as
permission to retry the request or rerun the task.
