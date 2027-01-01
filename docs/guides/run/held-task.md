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
result.

Two similar cases are failures, not holds, because the runner saw them
happen. If the task's own process exits without returning a result, for
example because it crashed or was killed, the task fails with
`"failure":"child_protocol"`. If its [deadline](retry.md#set-a-deadline-on-a-task)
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
| must happen at most once | Declare `once=` on the task before the run. See [Protect a write that must happen once](#protect-a-write-that-must-happen-once). |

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
stays for you. See "Recovery evaluators" in
[Run workers on a shared deployment](../deploy/shared-deployment.md), and
[Start an external job and wait for it](external-jobs.md) for a task that
starts a job in another system, repeats only lookups and polls after a lost
worker, and leaves one kind of hold, which an evaluator decides.

## Protect a write that must happen once

Declare the asset, and optionally the partition, that the task's effect
covers:

```python
@task(
    inputs={"value": "extract"},
    once={"asset": "warehouse:orders", "partition": "2026-12-20"},
)
def load(value):
    ...
```

RustFlow never starts this task again on its own once it may have acted: not
on resume, not on retry, not through rerun and not from a new run. Before the
body starts, the run records that the scope was admitted. That record stays
after the task succeeds, so a later run with the same scope waits instead of
writing it again: `rflow run` and `rflow resume` return exit `1` with that
task `ready`, and `rflow explain` names the run that holds the scope. A scope
with another partition runs as usual.

If the runner is lost while the task runs, or the task fails after it started,
the task is held with the same `rflow recovery list` and `inspect` commands as
above. `inspect` also shows `once_admissions`, and `rflow rerun` of the held
task is refused with `RERUN_UNCERTAIN`. Resolve the hold with one of the
following decisions.

### The write happened: record its result

If you checked the destination and the write completed, record the value the
task returned, as JSON. The task does not run again. `--evidence` is the
`sha256:` digest of what you checked, for example of the query output:

```sh
EVIDENCE="sha256:$(printf '%s' 'orders 2026-12-20: 42 rows' | sha256sum | cut -d' ' -f1)"
rflow recovery resolve --db run.sqlite --run "$RUN" --task load --epoch "$EPOCH" \
  --action reconcile-completion --value 42 --evidence "$EVIDENCE" \
  --actor alice --explanation "The orders table has the 2026-12-20 rows."
rflow resume dag.py --db run.sqlite
```

The task is now `succeeded` with that value, and `resume` runs the tasks that
were waiting for it. The value must be plain JSON (no `"$"` keys, no integer
beyond 64 bits) and the task must return the default codec; for any other
result, pass the retained result document with `--result PATH` instead.
For a `once=True` consumer task, pass the destination's record of the held
operation instead: `--consumed RECEIPT [--changed-rows N]` (see
[Never apply a version twice](../data/consumers.md#never-apply-a-version-twice)).

### The write did not happen: run it once more

If you accept that the original attempt might also have written, authorise
one repeat. `--risk` states the risk you accept:

```sh
rflow recovery resolve --db run.sqlite --run "$RUN" --task load --epoch "$EPOCH" \
  --action authorise-repeat --risk possible_overlap_and_duplicate_effects \
  --actor alice --explanation "Checked the orders table: the first load wrote nothing."
rflow resume dag.py --db run.sqlite
```

Recording the decision runs nothing. The next `rflow resume` runs the task body
once more on its original inputs.

### Free the scope but do not run it again

`release-exclusion` lets other tasks write the asset or partition again while
this task stays held and the tasks that need it keep waiting. It does not
authorise a repeat; you can still authorise one, or abandon the task, later:

```sh
EVIDENCE="sha256:$(printf '%s' 'load job 2026-12-20 stopped' | sha256sum | cut -d' ' -f1)"
rflow recovery resolve --db run.sqlite --run "$RUN" --task load --epoch "$EPOCH" \
  --action release-exclusion --evidence "$EVIDENCE" \
  --actor alice --explanation "The load job is stopped and will not write."
```

`rflow recovery inspect` shows every decision recorded for the hold. The same
`resolve` command again returns the same record with `"replayed":true`; a
different decision, or a different value, is refused with
`ENGINE_RESOLUTION_REFUSED` and records nothing.

## Limits

- None of these commands stops a process that is still running, or checks the
  destination for you.
- `once=` cannot be combined with `loss_policy`, checkpoint deferral or an
  ordered `unit: group`, and its partition is a literal key.
- The hold belongs to the database. Keep one database per protected target.
