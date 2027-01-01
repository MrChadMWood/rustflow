# Start an external job and wait for it
<!-- generated: status external-jobs -->
<!-- end generated: status external-jobs -->

Many tasks start work in another system, such as a warehouse query, a batch
job or a training run, and then wait for its result. Such a task should not
keep a worker busy while the job runs, and it must not start the job twice
when a worker is lost. This guide builds one in a DAG: the task names its
job before it contacts the other system, submits it at most once under that
name, polls it without holding a worker, and leaves only one kind of hold,
which code decides.

It uses a project target; see [Lay out a project](../automate/projects.md) and
[Run workers on a shared deployment](../deploy/shared-deployment.md) for both.

## Example

```text
warehouse/
  rflow_project.yml
  flows/
    nightly.py      # flow nightly, and the recovery evaluator nightly.lost_start
```

```yaml title="rflow_project.yml"
--8<-- "examples/guides/external-job/rflow_project.yml"
```

```python title="flows/nightly.py"
--8<-- "examples/guides/external-job/flows/nightly.py"
```

The flow is `extract`, then `transform`, then `publish`. `transform` takes
`extract`'s rows as its input, runs them through the remote system and
returns the result, which `publish` receives like any other input. The three
functions at the top of the file stand in for the remote system's client:
replace them with calls to your system's API. The stand-in accepts every
submission, including a second one under the same key, as a real system
without an idempotency check would.

## How the task waits

`transform` declares `deferral="checkpoint_v1"`, so each dispatch can end
with `defer(delay_ms=..., checkpoint=...)`: its attempt ends, its worker slot
is free, and the next dispatch starts no earlier than the delay with exactly
that checkpoint. Every dispatch receives the same `rows`. The task's work is
split into dispatches so that each one does at most one thing in the remote
system:

1. **Name the job.** The first dispatch has no checkpoint. It builds the
   job's key from `run_context()`: `run` and `task` are the same in every
   dispatch of this task in this run and differ in every other run. It
   commits the key as its checkpoint and defers at once. Nothing has left
   the process yet.
2. **Submit it once.** The next dispatch has the key. It asks the remote
   system for a job under that key, submits one only if there is none, and
   commits the job id with the key.
3. **Poll it.** Each later dispatch asks for the job's result and defers
   again with the same checkpoint until the job is done, then returns the
   result.

`run_context()` returns a context in every attempt. Beside `run` and `task`
it names the `flow` the run was submitted as and the dispatch's `attempt`
number, counted from 1; the fields that say why the run started (`params`,
a schedule's `key`, …) are `None` for a run that has none. Nothing is
declared for it. If your remote system takes a client token, pass the key as
that token; if it can list jobs by a label or name, `lookup` uses that.

## Why `loss_policy="retry_safe"` is safe here

When a worker is lost while `transform` runs (killed, out of memory, the
host stops), RustFlow cannot tell what the lost dispatch did. With
`loss_policy="retry_safe"` it dispatches the task again from its latest
committed checkpoint, and a task without a committed checkpoint is held
instead. What that means for each dispatch:

| Lost dispatch | Latest checkpoint | What happens next |
| --- | --- | --- |
| 1, naming the job | none | The task is held (`prior_dispatch_unresolved`): the evaluator below decides it. |
| 2, submitting | the key | Dispatched again with the key. If the lost dispatch's submission was accepted, `lookup` finds the job and nothing is submitted twice; otherwise it submits. |
| 3 and later, polling | the key and job id | Dispatched again and polls the same job. |

A lost dispatch also never spends a retry. A task that raises an error
fails as usual; add `retry=` for errors your remote system reports as
temporary.

## Decide the remaining hold in code

A lost first dispatch is held because RustFlow never starts a task cold
after it may have acted. Here it cannot have acted, but the evaluator still
checks: `nightly.lost_start` reads the hold, looks the same key up and
returns `established_non_start` when the remote system has no job under it.
The hold closes with the actor `evaluator:nightly.lost_start`, and the task
starts again from its first dispatch, under the same key. If a job exists,
it returns `no_action` and the hold stays for you; see
[Resolve a held task](held-task.md).

The project file grants the evaluator that one action in
`recovery.settings.nightly.lost_start.allow`. A worker with the
`automation` role scans the open holds every `every` (30 seconds unless
you set it) and offers each matching hold once, and a worker with the
`tasks` role runs the evaluator; `rflow run --target dev` has both roles,
so a scheduled invocation that runs at or after the next scan decides the
hold and then runs the task. See
"Recovery evaluators" in
[Run workers on a shared deployment](../deploy/shared-deployment.md) for its
settings (`after`, `every`, `max-actions`, `paused`) and for
`rflow recovery evaluate --dry-run`.

## Cap the jobs outstanding in the remote system

The named limit `remote-jobs` admits two `transform` dispatches at a time,
across every run and worker of the target. A deferred task keeps its slot
while it waits, in no process, so at most two jobs are outstanding in the
remote system at once; a third run's `transform` waits until one
of them returns. `rflow limits show remote-jobs --target dev` lists the
holders. Other tasks are not members and run as usual.

## Run it

From the project directory, with the stand-in's directory created:

```sh
mkdir jobs
export EXTERNAL_JOBS="$PWD/jobs"
rflow run --apply --target dev nightly --run-id nightly-1
```

The command applies the project, starts run `nightly-1` and works until it
is finished. While `transform` waits it sleeps until the next dispatch is
due; it exits `0` once `publish` has succeeded. Read the run:

```sh
rflow deploy inspect --target dev --run-id nightly-1
```

`transform` has `"value":[1,2,3]` and four attempts (one dispatch to name
the job, one to submit it, two polls), and `publish` has
`"value":{"published":3}`. `jobs/accepted.jsonl` has one line, the job
accepted under the key `nightly-1.transform`.

Run the same command again and it replays the finished run: nothing is
submitted.

## Run it from a scheduler

A scheduler that starts `rflow run --target dev nightly` every 15 minutes
should bound each invocation, so that a slow remote job does not keep the
command running past the next start:

```sh
rflow run --target dev nightly --max-wall 14m
```

At the bound the command stops claiming, finishes what it holds and exits
`0`, and the run stays active: the next invocation (with or without
`nightly`) continues it, at the checkpoint the last dispatch committed.

Without `FLOW`, `rflow run --target dev` does what is due now and exits; a
task that waits for its next poll is left for the next invocation. With
`--idle-exit SECONDS` the worker waits up to that long for work before it
exits, and a deferred dispatch that becomes due is work. A poll interval
shorter than the idle exit therefore keeps the command running for as long
as the remote job runs: with `POLL_MS = 2000` and `--idle-exit 5`, the
worker is never idle for five seconds while a job is outstanding. Either
poll less often than the idle exit, or bound the command with `--max-wall`.

## What can go wrong

| Situation | What happens | Do |
| --- | --- | --- |
| the first dispatch's key depends on the time or `attempt` | a second dispatch names another job, and submits it | Build the key from `run` and `task` only. |
| a linked [rerun](rerun.md) | it is a new run with a new key, and submits a new job | Expected: rerun only when a new job is wanted. |
| the remote system cannot find a job by key | `lookup` must scan every job | Use a client token or a label in a real system. |
| you [cancel](cancel.md) the run | the remote job keeps running | Cancel it in the remote system too. |

## Related

- [Resume a run](resume.md#resume-a-task-that-waits-on-purpose) explains
  deferral and checkpoints.
- [Resolve a held task](held-task.md) covers holds no code decides.
- [Limit how many tasks run at once](../automate/limits.md) caps the jobs
  outstanding.
