# Resolve a held task

When the runner disappears while a task is running, RustFlow cannot tell
whether the task's side effects happened, so it marks the task `held` instead
of running it again. This guide shows how to find a held task, how to avoid
holds for tasks that are safe to repeat, and how to resolve a hold on a task
that protects an external write.

## How a task becomes held

A task is held when its attempt started but no result was accepted, for
example because:

- the runner was killed or the machine stopped while the task ran;
- you [cancelled](cancel.md) the task while it was running;
- its [deadline](retry.md#set-a-deadline-on-a-task) passed while it ran.

A held task's code may still be running, or may have finished. When the
runner is killed, the task's own process can keep running and finish its
work; the task stays held all the same, because RustFlow never accepted a
result.

## Find held tasks

```sh
flow inspect --db run.sqlite
```

```json
{"version":1,"tasks":{"extract":{"status":"succeeded","value":21},"load":{"status":"held"},"report":{"status":"blocked"}}}
```

`report` needs the result of `load`, so it is `blocked`. Tasks that do not
depend on the held task still run.

Right after a crash, a running task can still show `pending`. RustFlow decides
that the attempt was lost only when its lease ends. `flow resume` waits for
that, then reports the task as `held` and exits `1`:

```sh
flow resume dag.py --db run.sqlite
```

Resuming again does not change a hold. `flow rerun` refuses to select a held
task, or a task blocked by one.

## Decide what to do

Check the system the task writes to, then pick one:

| The task's effect… | Do this |
| --- | --- |
| is safe to repeat | Declare `loss_policy="retry_safe"` so that a lost attempt runs again instead of being held. |
| must happen at most once | Declare `once=` on the task. A hold can then be resolved with `flow recovery`, below. |
| neither, and the run is held | Start a new run with a fresh database after checking the effect. The held run keeps its history. |

## Let a safe task run again

If running the task twice is harmless, declare it:

```python
@task(inputs={"value": "extract"}, loss_policy="retry_safe")
def load(value):
    ...
```

After a lost attempt, the next `flow resume` runs the task again and its
consumers continue. In YAML, write `loss_policy: retry_safe` under the task.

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
on resume, not on retry and not through rerun. When it is held, you resolve it
with one of three `flow recovery` commands.

### Read the hold

Use the absolute path of the database:

```sh
DB="$PWD/run.sqlite"
flow recovery list "$DB" --limit 10 --json
flow recovery authority "$DB" --json
```

`list` gives each hold's `invocation.revision`, `attempt` and `generation`.
`authority` gives the database's `namespace` and `incarnation`. The commands
below use these values, with the run name `local-preview-v1` that a local run
uses:

```sh
REVISION=sha256:...   # invocation.revision from list
ATTEMPT=...           # attempt from list
GENERATION=1          # generation from list
NAMESPACE=...         # namespace from authority
INCARNATION=...       # incarnation from authority
```

`ACTOR` and `REASON` below are labels you choose. They are stored with the
decision so that others can see who resolved the hold and why.

### The write happened: record its result

If you checked the destination and the write completed, record the value the
task would have returned. It must be `null`, `true`, `false` or an integer.
The task does not run again:

```sh
flow recovery reconcile-once "$DB" "$NAMESPACE" "$INCARNATION" \
  local-preview-v1 "$REVISION" load "$ATTEMPT" "$GENERATION" 42 \
  alice load-confirmed --json
flow resume dag.py --db run.sqlite
```

The task is now `succeeded` with that value, and `resume` runs the tasks that
were waiting for it.

### The write did not happen: run it once more

If you accept that the original attempt might also have written, record one
deliberate repeat. The replacement is named after the original, with run
`local-preview-repeat-v1`, and the last argument states the risk you accept:

```sh
flow recovery repeat-once "$DB" "$NAMESPACE" "$INCARNATION" \
  local-preview-v1 "$REVISION" load "$ATTEMPT" "$GENERATION" \
  local-preview-repeat-v1 "$REVISION" load \
  alice rerun-load possible_overlap_and_duplicate_effects --json
flow resume dag.py --db run.sqlite
```

Recording the decision runs nothing. The next `flow resume` runs the task body
once more on the original inputs. When it succeeds, its result becomes the
task's result. Only one repeat is allowed. If the repeat is lost too, record
its result with `reconcile-once`.

### Leave it unresolved but free the scope

`release-without-repeat` lets other tasks use the asset or partition again
while this task stays held and its consumers stay blocked:

```sh
flow recovery release-without-repeat "$DB" "$NAMESPACE" "$INCARNATION" \
  local-preview-v1 "$REVISION" load "$ATTEMPT" "$GENERATION" alice not-needed --json
```

After a release, the hold no longer appears in `flow recovery list`, and it
can no longer be reconciled or repeated.

### Read what was decided

```sh
flow recovery once-reconciliation "$DB" local-preview-v1 "$REVISION" load --json
```

The record names the action (`reconcile_completed` or
`adopt_deliberate_repeat`), the actor, the reason and the attempt. Running the
same `reconcile-once` command again returns the same record. A different
value, a stale attempt or generation, or a hold that was released is refused
with `ONCE_RECONCILE_DENIED`.

From Python, the same operations are `reconcile_once`, `repeat_once`,
`release_without_repeat` and their history readers in `flow_sdk`. On
PostgreSQL, see the [`flow recovery` reference](../reference/cli/recovery.md)
for the `--postgres-socket` form.

## Limits

- None of these commands stops a process that is still running, or checks the
  destination for you.
- `once=` applies to tasks that pass plain values (no `--artifact-root`) and
  run without worker placement. It cannot be combined with `loss_policy`,
  deadlines or checkpoint deferral.
- The hold belongs to the database. Keep one database per protected target.
