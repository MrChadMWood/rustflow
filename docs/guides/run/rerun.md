# Rerun selected tasks
<!-- generated: status rerun -->

!!! info "Status"

    **Rerun selected tasks:** available; a plan that combines it with certain other features or options is refused before anything runs: [`LINKED_OBJECTS_REQUEST_SCOPE`](../../reference/diagnostics.md#LINKED_OBJECTS_REQUEST_SCOPE), [`OBJECTS_WITH_REPAIR`](../../reference/diagnostics.md#OBJECTS_WITH_REPAIR), [`REPAIR_ON_RUN`](../../reference/diagnostics.md#REPAIR_ON_RUN), [`YAML_WITH_REPAIR`](../../reference/diagnostics.md#YAML_WITH_REPAIR).

    [Feature status](../../reference/feature-status.md) lists every feature.

<!-- end generated: status rerun -->

`rflow rerun` runs the tasks you choose again as a new run in the same
database, linked to the original run, and reuses the accepted results of every
task you did not choose. The original run and its history stay exactly as
they were.

Use it after a failure whose cause you have fixed outside the code. To finish
an interrupted run instead, use [Resume a run](resume.md).

## Example

Create `dag.py` in a fresh working directory. `B` fails until a file named
`fixed` exists:

```python title="dag.py"
--8<-- "examples/guides/rerun/dag.py"
```

Run it, naming the run `first`:

```sh
rflow run dag.py --db run.sqlite --run-id first
```

The run exits `1`: `A` and `D` succeeded, `B` failed, and `C`, which needs
`B`, is `upstream_failed`. Name the tasks to run again and preview the
result:

```sh
rflow inspect --db run.sqlite --run-id first
rflow rerun dag.py --parent first --from B --from C --db run.sqlite --dry-run
```

The dry run reads the database and checks the source file. It does not import
your code, start a task or write anything. Its JSON report holds a `decision`
object whose `tasks` list says what happens to each task:

```json
{"decision": {"counts": {"bind": 2, "run": 2, "skip": 0}, "parent": "first", "parent_revision": "sha256:db250144f426b14d198b478b0a86a69f090a427440f87600e05bcc1ac8f18e4c", "tasks": [{"action": "bind", "commit": "sha256:3569c9eb8fc071ac770196ceed0dfa8085a6b15b191b3ee5be1d57d03932cc11", "reason": "reused", "source_run": "first", "task": "A"}, {"action": "run", "reason": "selected", "task": "B"}, {"action": "run", "reason": "selected", "task": "C"}, {"action": "bind", "commit": "sha256:2c9377002f455addecba10b1446784df8de227885d335bc0863223812c46ba1b", "reason": "reused", "source_run": "first", "task": "D"}]}, "dry_run": true, "route": "engine", "version": 1}
```

| `action` | Meaning |
| --- | --- |
| `run` | The task runs again in the new run. `reason` says why: `selected`, `downstream`, `upstream` or `changed`. |
| `bind` | The new run reuses the task's accepted result from `source_run`, without running it. |
| `skip` | The task is not selected and has no result to reuse, so it does not run. |

By default only the named tasks run. Selecting `C` alone is refused with
`RERUN_MISSING_PREREQUISITE`, because its input `B` has no accepted success
to reuse.
When the input's value was let go by value retention, the refusal is
`RERUN_INPUT_EXPIRED` instead; add `--upstream` to run its producer again,
or restore the value ([Let old values go](../deploy/retention.md#let-old-values-go)).

## Add downstream or upstream tasks

- `--downstream` adds every task that depends on a named task.
- `--upstream` adds the predecessors that have no accepted success, and stops
  at results that can be reused.

Both of these select `B` and `C` and reuse `A`:

```sh
rflow rerun dag.py --parent first --from B --downstream --db run.sqlite --dry-run
rflow rerun dag.py --parent first --from C --upstream --db run.sqlite --dry-run
```

A run that still has an undecided task, such as a [held](held-task.md) task
or one that is still running, is refused with `RERUN_UNCERTAIN`: rerun does
not resolve uncertainty.

## Run the selection

Fix the external condition that made `B` fail, without editing `dag.py`, then
run the selection as a new run named `second`:

```sh
touch fixed
rflow rerun dag.py --parent first --from B --from C --run-id second --db run.sqlite
rflow inspect --db run.sqlite --run-id first
rflow inspect --db run.sqlite --run-id second
```

Use either `--dry-run` or `--run-id`, not both. Only `B` and `C` run; the
new run reuses the results of `A` and `D`. The run `first` still shows the
original failure of `B`. Repeating the same command prints the same report
with `"replayed": true` and runs nothing; a different selection under a name
that is already used is refused.

For a YAML workflow, add `--yaml dag.yaml`. On PostgreSQL, use `--postgres`
in place of `--db run.sqlite`. In a project, `--target T` (and `--project
DIR` outside it) names the target's deployment instead: the new run is
submitted there, the target's own worker (`rflow worker --once`, as `rflow run
--target T` starts) does the work available, and the reply is the new run's
report after it. `--slots 0` only submits.

The new run keeps why its parent started: it carries the parent's run
context, so `run_context()` in its tasks returns the parent's schedule tick,
backfill key or parameters. An ordered task keeps the parent's stream units,
so a repaired day occupies the day it repairs (see
[Ordered days](../automate/schedules.md)).

## Change the code

`rflow rerun` reads the source file you give it, which may differ from the
original. A task runs again with `"reason": "changed"` when its own function
changed, or a task function it names. A change anywhere else in the file, such
as an import, a helper, a constant or a comment between tasks, changes every
task. Tasks after a changed task run again because their inputs may change. A
task whose code did not change keeps the original definition. If it has to
run again, it runs the original code, so its result never comes from a mix of
old and new code. Preview with `--dry-run` to see what will run.

In a YAML workflow a task's code is its function in the implementation file
and its own entry under `producers`: `inputs`, `after`, `bind` and its uses,
`retry` and its other options. Editing one entry changes that task alone.
Editing a function changes every producer that names it, and editing the
roles of an asset changes the tasks that bind it, wherever the roles are
declared. Adding a producer, or removing one that no task depends on, leaves
the other tasks reusable. No manifest key is shared by every task: comments,
`dag_id`, the order of keys and the split into fragments change no task. In
the implementation file, an import, a helper or other code outside the named
functions still changes every task. `rflow resume` still needs both files
byte for byte.

## Continue a rerun after the runner stops

The new run is a run like any other. Continue it with `rflow resume`, the
source it was started with, and its name:

```sh
rflow resume dag.py --db run.sqlite --run-id second
```

Tasks that already finished, were cancelled or are held do not run again.

## Runs that keep values in an artifact store

A run started with `--artifact-root` or `--object-store` keeps its larger
values there. Give the rerun the same store, so reused values are read back
and new ones are stored beside them:

```sh
rflow rerun dag.py --parent first --from B --from C --run-id second --db run.sqlite \
  --artifact-root "$PWD/cas"
```

Add `--trust-codecs` when the workflow declares a pickle or custom codec, as
for the original run. See [Task values and storage](../author/values.md).

A run that the execution engine does not run yet (for example one with
once-only tasks, body repair,
partition mappings, assets or resources) uses an older form of the command:
name the original database with `--from-db`, the tasks with `--task`, and a
new database with `--db`, and continue it with `rflow resume-linked`.
`rflow rerun --help` and the [`rflow rerun` reference](../../reference/cli/rerun.md)
describe the `--parent` form; `rflow.local.rerun` is the Python form of the
older one; pass it the same `artifact_root`,
`object_store` and `trust_codecs` as the command line.

A task is reused only when every output of its parent result is intact. A
reused value whose bytes are missing, corrupt or not in the stores you named
is refused with `RERUN_MISSING_PREREQUISITE` before anything is written;
RustFlow never recomputes it silently. If you have an exact copy of the
bytes, put it back with `rflow artifact-restore`, as
[Task values and storage](../deploy/storage.md)
describes, and rerun again. If you have no copy and running the producer
again is safe, select it as well, `--from A --from B`, or add `--upstream`,
which also selects each predecessor without an accepted success or whose
retained bytes are gone. Here it selects the failed `B` with `C`:

```sh
rflow rerun dag.py --parent first --from C --upstream --run-id second --db run.sqlite \
  --artifact-root "$PWD/cas"
```

The older `--from-db` form of the command is refused on an execution-engine
database with `ENGINE_RERUN_FORM`. Its diagnostic names the linked command
with the same tasks, expansion and store options, and nothing is written.

## What can go wrong

| Message | Cause | Do |
| --- | --- | --- |
| `RERUN_UNCERTAIN` | the parent run still has a held task | [Resolve the hold](held-task.md) first. |
| `RERUN_MISSING_PREREQUISITE` | a reused value's bytes are missing or corrupt | Restore them, or select the producer too (`--upstream`). |
| `ENGINE_RERUN_FORM` | the older `--from-db` form on an execution-engine database | Use the command the message names. |

A rerun never changes the original run, never clears a hold and never
repeats a task you did not select, unless the source changed.

## Related

- [Resume a run](resume.md) finishes an interrupted run instead.
- [Backfill](../automate/backfills.md) repairs a failed member with a linked
  rerun.
- [`rflow rerun`](../../reference/cli/rerun.md) lists every option.
