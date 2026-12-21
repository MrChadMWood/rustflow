# Rerun selected tasks

`flow rerun` runs the tasks you choose again in a new database, linked to the
original run, and reuses the accepted results of every task you did not
choose. The original run and its history stay exactly as they were.

Use it after a failure whose cause you have fixed outside the code, or with a
body-only code fix. To finish an interrupted run instead, use
[Resume a run](resume.md).

## Preview the selection

Suppose `flow run dag.py --db original.sqlite` left `A` succeeded, `B` failed,
`C` blocked and an independent `D` succeeded, with `A → B → C`. Name the tasks
to run again and preview the result:

```sh
flow inspect --db original.sqlite
flow rerun dag.py --from-db original.sqlite --task B --task C --dry-run
```

The dry run reads the original database and checks the source file. It does
not import your code, start a task or create anything. Its JSON report holds
a `rerun` object with these fields:

| Field | Meaning |
| --- | --- |
| `selected` | The tasks that will run. |
| `reused` | For each selected task, the accepted results it will read from the original run. |
| `parent_revision`, `revision` | The original run's revision and the new one. |

Here `reused.B.A` is the original success of `A`. `C` reuses nothing from
`B`: it waits for the new result of `B`.

By default only the named tasks run. Selecting `C` alone is refused, because
its input `B` has no accepted success to reuse.

## Add downstream or upstream tasks

- `--include-downstream` adds every task that depends on a named task.
- `--include-upstream` adds the predecessors that have no accepted success,
  and stops at results that can be reused.

Both of these select `B` and `C` and reuse `A`:

```sh
flow rerun dag.py --from-db original.sqlite --task B --include-downstream --dry-run
flow rerun dag.py --from-db original.sqlite --task C --include-upstream --dry-run
```

You can select a task that succeeded, failed, or is blocked by a failure. A
task that is held, still running or blocked only by a hold or cancellation is
refused: rerun does not resolve uncertainty. See
[Resolve a held task](held-task.md).

## Run the selection

Fix the external condition that made `B` fail, without editing `dag.py`, then
run the selection into a new database:

```sh
flow rerun dag.py --from-db original.sqlite --task B --task C --db rerun.sqlite
flow inspect --db original.sqlite
flow inspect --db rerun.sqlite
```

Use either `--dry-run` or `--db`, not both. The new database must not exist
yet. Only `B` and `C` run. The original database still shows the original
failure of `B` and the results of `A` and `D`.

From Python:

```python
from flow_sdk import local

preview = local.rerun("dag.py", "original.sqlite", ["B", "C"], dry_run=True)
report = local.rerun("dag.py", "original.sqlite", ["B", "C"], db="rerun.sqlite")
```

For a YAML workflow, add `--yaml dag.yaml` (or `yaml="dag.yaml"`). Both files
must be unchanged.

## Fix a task's code

Keep `dag.py` unchanged and copy it to `fixed.py`. In the copy, change only
the bodies of the tasks you select, then name them with `--repair-task`:

```sh
flow rerun dag.py --from-db original.sqlite --task B --include-downstream \
  --repair-task B --repair-source fixed.py --dry-run
```

Replace `--dry-run` with `--db rerun.sqlite` to run it. Only `B` runs from
`fixed.py`; other selected tasks use the original source. A change to anything
else, such as a decorator, an input, a signature, an import or a helper
function, is refused before anything runs. To apply that kind of change, start
a new run with a fresh database.

## Continue a rerun after the runner stops

Use `flow resume-linked` on the new database, with the original source and,
if you used one, the same repair file:

```sh
flow resume-linked dag.py --db rerun.sqlite --repair-source fixed.py
```

It needs neither the original database nor a new selection. Tasks that
already finished, were cancelled or are held do not run again.

## Values stored in an artifact directory

If the run passed values through `--artifact-root`, give the same directory
to `rerun` and `resume-linked`. A reused value whose bytes are missing or
corrupt is refused; RustFlow never recomputes it silently. If you have an
exact copy of the bytes, put it back with `flow artifact-restore`:

```sh
flow artifact-restore A /private/backup/a.bin --db original.sqlite \
  --artifact-root /absolute/private/cas
```

The command checks the copy's length and SHA-256 against the stored result
and refuses a mismatch. If you have no copy and running the producer again is
safe, select it as well: `--task A --task B`.

## What rerun does not do

- It does not change the original run or clear a hold.
- It does not apply changes to task declarations.
- It does not repeat a task you did not select.
