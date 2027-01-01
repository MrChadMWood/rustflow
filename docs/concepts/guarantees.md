# What RustFlow guarantees

This page states what you can rely on, and what you cannot. Each guarantee
holds on SQLite and on PostgreSQL, and is exercised by RustFlow's tests
through the installed `rflow` command, including with processes killed at
the worst moments.

## What holds

### A succeeded task is never run again in its run

Once a task's result is accepted, it is final for that run. Resume,
repeated commands, extra workers and restarts do not run the task again or
replace its result. A *rerun* makes a new, linked run and leaves the
original untouched.

### One attempt at a time, and only the latest can finish

A task is run by the worker that *claims* it. The claim is a database
transaction, so two workers cannot both get it. Each claim has a number,
the *epoch*. A result is accepted only from the current epoch: if a worker
was presumed lost and the task moved on, the old worker's late answer is
refused.

### An attempt with an unknown outcome is not repeated by default

If an attempt started and its worker disappeared, RustFlow cannot know
whether the task's side effects happened. The task becomes `held`, its run
`blocked`, and nothing runs it again until a person, or a recovery rule you
wrote, records a decision. Each decision is stored with who made it and
why. Tasks that do not depend on the held task keep running.

You can change the default per task: `loss_policy="retry_safe"` says the
task may simply run again.

### A result is stored before anything depends on it

A task's value is encoded and stored, with a digest, before the task is
marked succeeded. A consumer receives that stored
value, decoded to the same Python type. If the process dies between the
task's return and the commit, the task did not succeed: it is held or
retried by the rules above, never half-recorded.

### A schedule tick runs at most once

Each tick of a schedule has a key. Requesting its run is a transaction on
that key, so many workers evaluating the same schedule start one run per
tick. The same holds for a trigger's event, a sensor's request and a
backfill's member.

### A target runs only what was applied

`rflow run --target` refuses to run a project that differs from what the
target last applied, unless you pass `--apply`. A plan file applies only to
the state it was computed from; if the target changed in between, the apply
is refused and you plan again.

### A refusal writes nothing

When RustFlow refuses a command, it says so with a named code, exits with
a status other than `0` (`2` for most commands) and leaves the store as it
was. The
[diagnostics reference](../reference/diagnostics.md) lists every code and
what to do.

## What is not guaranteed

- **Exactly-once side effects in general.** RustFlow controls when your
  function is called, not what the systems it calls do. It guarantees that
  it will not call an uncertain task again on its own. For an effect that
  must happen at most once even across operator decisions, declare
  `once=` on the task; see
  [Resolve a held task](../guides/run/held-task.md).
- **That cancelled code stops at once.** Cancelling marks the task and
  refuses its late result. Code that is already running may run on for a
  while.
- **Punctual schedules.** A tick starts when something next runs a worker.
- **Protection from the code it runs.** Tasks run with the worker's
  permissions. RustFlow is not a sandbox.
- **Durability beyond the store's.** State is as durable as the SQLite
  file's disk or the PostgreSQL server. Back them up as you would any
  database.
- **Format stability.** In the Alpha Preview, stored formats can change
  between builds.

## Related

- [How a run executes](execution.md) shows the mechanism behind these.
- [Loss, holds and recovery](recovery.md) explains the hold in full.
- [Trade-offs and when not to use RustFlow](trade-offs.md) lists the costs.
