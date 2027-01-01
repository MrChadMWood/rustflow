# Resolve a held task
<!-- generated: status holds once -->

!!! info "Status"

    **Held tasks and loss policy:** available; a plan that combines it with certain other features or options is refused before anything runs: [`LOSS_POLICY_REQUEST_SCOPE`](../../reference/diagnostics.md#LOSS_POLICY_REQUEST_SCOPE), [`LOSS_POLICY_ROUTE`](../../reference/diagnostics.md#LOSS_POLICY_ROUTE).

    **Effects that must happen once:** available; a plan that combines it with certain other features or options is refused before anything runs: [`ONCE_REQUEST_SCOPE`](../../reference/diagnostics.md#ONCE_REQUEST_SCOPE), [`ONCE_ROUTE`](../../reference/diagnostics.md#ONCE_ROUTE), [`ONCE_WITH_FACET`](../../reference/diagnostics.md#ONCE_WITH_FACET).

    [Feature status](../../reference/feature-status.md) lists every feature.

<!-- end generated: status holds once -->

When the runner disappears while a task is running, RustFlow cannot tell
whether the task's side effects happened, so it marks the task `held` instead
of running it again. This guide shows how to find a held task, how to decide
what happens to it, and how to avoid holds for tasks that are safe to repeat.

## How a task becomes held

A task is held when its attempt started but no result was accepted, and
nothing proves what the attempt did:

- the runner was killed, or the machine stopped, while the task ran;
- you [cancelled](cancel.md) the task while it was running.

A held task's code may still be running, or may have finished. When the
runner is killed, the task's own process can keep running and finish its
work; the task stays held all the same, because RustFlow never accepted a
result. Killing only the `rflow run` or `rflow resume` command stops its
runner too: the runner stops the task processes it started and exits, so
the run does not go on without the command.

Two similar cases are failures, not holds, because the runner saw them
happen. If the task's own process exits without returning a result, for
example because it crashed or was killed, the task fails with
`"failure":"child_protocol"`. If its [deadline](deadlines.md)
passes while it runs, RustFlow stops it and the task fails with
`"failure":"deadline"`. Neither is retried, with or without an artifact
store.

## Find held tasks

This `dag.py` stands in for a pipeline whose `load` writes to another system:

```python title="dag.py"
--8<-- "examples/guides/held-task/dag.py"
```

Suppose the runner was killed while `load` ran. Read the database:

```sh
rflow inspect --db run.sqlite
```

Right after a crash, `load` can still show `running`. RustFlow decides that
the attempt was lost only when its lease ends, about 15 seconds after the
runner last renewed it. `rflow resume` waits for that, then reports the task
as `held` and exits `1`:

```sh
rflow resume dag.py --db run.sqlite
```

```json
{"cancel_requested":false,"context":null,"counts":{"held":1,"succeeded":2,"waiting":1},"created_at_ms":1797842806187,"revision":"sha256:c1d91ba33c616fb008bc62e29a3cc2076197ee078e76c2e163aed06194277b6e","route":"engine","run":"run-1bb1c5813e2b4d150cba63f9fa211c17","sealed":true,"state":"blocked","task_count":4,"tasks":{"extract":{"attempts":1,"outputs":{"return":{"codec_contract":"sha256:acf9c513bac95320dc0f68903484b4795af6c8a727b8325e07a6e4960d28b98d","digest":"sha256:6f4b6612125fb3a0daecd2799dfd6c9c299424fd920f9b308110a2c1fbd8f443","representation":"inline","size":2}},"retries_used":0,"state":"succeeded","trigger_rule":"all_success","value":21},"independent":{"attempts":1,"outputs":{"return":{"codec_contract":"sha256:acf9c513bac95320dc0f68903484b4795af6c8a727b8325e07a6e4960d28b98d","digest":"sha256:7902699be42c8a8e46fbbb4501726517e86b22c56a189f7625a6da49081b2451","representation":"inline","size":1}},"retries_used":0,"state":"succeeded","trigger_rule":"all_success","value":7},"load":{"attempts":1,"retries_used":0,"state":"held","trigger_rule":"all_success"},"report":{"attempts":0,"retries_used":0,"state":"waiting","trigger_rule":"all_success"}},"version":1}
```

`report` needs the result of `load`, so it keeps `waiting`, and the run's
`state` is `blocked`. A blocked run still counts as active toward its flow's
`max-active-runs`; on a project target, `rflow schedules list` and
`rflow schedules show` report the flow's `flow_runs` (`unfinished`,
`open_holds`) and an `attention` line when a hold keeps the flow at its limit,
and `rflow recovery list --target T` lists the holds. RustFlow never resolves
a hold on its own. Tasks that do not depend on the held task, such as
`independent`, still run. Resuming again does not change a hold, and
[`rflow rerun`](rerun.md) refuses a run that still has one.

`rflow recovery list` shows the open holds of the database:

```sh
rflow recovery list --db run.sqlite
```

```json
{"holds":[{"commit":null,"epoch":1,"opened_at_ms":1797842821437,"reason":"prior_dispatch_unresolved","run":"run-1bb1c5813e2b4d150cba63f9fa211c17","state":"open","task":"load"}],"next":null,"route":"engine","version":1}
```

`reason` is `prior_dispatch_unresolved` when the runner was lost and
`cancelled_after_admission` when you cancelled a running task. The commands
below need the hold's `run`, `task` and `epoch`. Set them once:

```sh
RUN=run-1bb1c5813e2b4d150cba63f9fa211c17   # run from list
EPOCH=1                                    # epoch from list
```

`rflow recovery inspect` shows one hold in detail, with any decisions already
recorded:

```sh
rflow recovery inspect --db run.sqlite --run "$RUN" --task load
```

On PostgreSQL, use `--postgres` in place of `--db run.sqlite` on every
`rflow recovery` command in this section.

## Decide what to do

Check the system the task writes to, then record one decision with
`rflow recovery resolve`. `--actor` is your name, without spaces (for example
`alice` or `ops@example.com`). `--explanation` is a sentence on one line that
says why the decision is safe. Both are stored with the decision so that
others can see who resolved the hold and why.

| The task's effect… | Do this |
| --- | --- |
| is safe to repeat, or did not happen | Run it again: `--action authorise-repeat`. |
| is not needed any more | Give up on the task: `--action abandon`. |
| must happen at most once | Declare `once=` on the task before the run. See [Protect an effect that must happen once](once-only.md). |

### Run the task again

```sh
rflow recovery resolve --db run.sqlite --run "$RUN" --task load --epoch "$EPOCH" \
  --action authorise-repeat --risk possible_overlap_and_duplicate_effects \
  --actor alice --explanation "Checked the target table: the first load wrote nothing."
rflow resume dag.py --db run.sqlite
```

`--risk possible_overlap_and_duplicate_effects` states the risk you accept:
the first attempt may still be running or may already have written. Recording
the decision runs nothing and closes the hold. The next `rflow resume` runs
`load` again on its original inputs, then the tasks that were waiting for it,
and exits `0` once every task has succeeded.

A hold that comes from a cancellation cannot be repeated; abandon it instead.

### Give up on the task

```sh
rflow recovery resolve --db run.sqlite --run "$RUN" --task load --epoch "$EPOCH" \
  --action abandon --actor alice --explanation "The report no longer needs this load."
rflow resume dag.py --db run.sqlite
```

The task becomes `cancelled` and never runs again. Recording the decision
also marks the tasks that needed it `upstream_failed`; the next `rflow resume`
runs whatever else is left and finishes the run.

Running the same `resolve` command again returns the same record with
`"replayed":true`. A different decision for a hold that is already resolved
is refused with `ENGINE_RESOLUTION_REFUSED`, and nothing is recorded.

## Let a safe task run again on its own

If running the task twice is always harmless, declare it, and a lost attempt
runs again without a decision from you:

```python
@task(inputs={"value": "extract"}, loss_policy="retry_safe")
def load(value):
    ...
```

After a lost attempt, the next `rflow resume` runs the task again and its
consumers continue. In YAML, write `loss_policy: retry_safe` under the task.
A task that declares `loss_policy` cannot also declare `deadline_at_ms`.
It can also declare `retry`, so the same task is re-run after a lost worker
and retried after a `RetryTask` failure (a lost attempt spends no retry),
and any task of the flow can use a trigger rule. Only a plan that another
option keeps off the execution engine refuses both combinations with
`LOSS_POLICY_ROUTE`.

## Let code decide some holds

A recovery evaluator (`@recovery` in a flow file) takes these same
decisions for holds that code can judge, as the actor `evaluator:NAME`, and
is refused for the same reasons you would be; whatever it does not resolve
stays for you. See
[Decide recovery automatically](../automate/recovery-evaluators.md), and
[Start an external job and wait for it](external-jobs.md) for a task that
starts a job in another system, repeats only lookups and polls after a lost
worker, and leaves one kind of hold, which an evaluator decides.

## What can go wrong

| Message or state | Cause | Do |
| --- | --- | --- |
| `load` still `running` after a crash | its lease has not ended yet | `rflow resume` waits for it, about 15 seconds. |
| `ENGINE_RESOLUTION_REFUSED` | a second, different decision for a resolved hold, or a repeat of a cancellation | `rflow recovery inspect` shows the decision recorded. |
| `RERUN_UNCERTAIN` | `rflow rerun` of a run that still has a hold | Resolve the hold first. |
| `LOSS_POLICY_ROUTE` | a feature keeps the plan off the execution engine | Drop `loss_policy`, or that feature. |

None of these commands stops a process that is still running or checks the
destination for you. The hold belongs to the database, so keep one database
per protected target.

## Related

- [Protect an effect that must happen once](once-only.md) keeps a task from
  repeating across runs.
- [Start an external job and wait for it](external-jobs.md) decides one kind
  of hold in code.
- [Loss, holds and recovery](../../concepts/recovery.md) explains why a lost
  attempt is held.
