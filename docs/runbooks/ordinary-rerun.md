# Rerun selected tasks in a fresh SQLite revision

Use the composed Linux CPython preview wheel with ordinary selected-rerun
support. Keep the original SQLite database and the **exact original source
bytes**. This operation creates a linked revision of the same logical run in
a separate, fresh SQLite file; it does not repair or resume the original run.

## Plan the selection

Suppose `flow run dag.py --db original.sqlite` left `A` succeeded, `B` failed,
`C` blocked, and independent `D` succeeded, with the dependency chain
`A → B → C`. Inspect the original, then name exactly the tasks you want to run:

```sh
flow inspect --db original.sqlite
flow rerun dag.py --from-db original.sqlite --task B --task C --dry-run
```

Dry-run reads the retained state and checks the source bytes without importing
the DAG, dispatching work, or creating a target. The JSON envelope has
`version: 1` and a `rerun` object with:

| Field | Meaning |
| --- | --- |
| `parent.namespace`, `parent.incarnation` | Identity of the original deployment |
| `parent_revision`, `revision` | Original and selected-rerun revisions |
| `selected` | Task names to execute |
| `reused` | Receipts by consumer and omitted producer; each has the exact accepted `commit` ID and `outcome` digest |

In this example `reused.B.A` names the original success of `A`. `C` has no
reused receipt for `B`: it needs the newly accepted `B` result from the target.
Selecting `C` alone is refused because omitted `B` has no accepted success.
Nothing implicitly adds prerequisites or descendants. An omitted prerequisite
must have an exact compatible retained success; `False`, `None`, and signed
64-bit integer results retain their types and values.

Select tasks that have an accepted success or failure, or are still queued
and proven permanently blocked by an accepted failure (possibly through
other queued tasks). A displayed `blocked` status alone is not enough: a hold
or cancellation can also block a task. Held or uncertain selected work is
refused. Do not use rerun to resolve uncertainty or assume a failed ordinary
task had no external effects. Only repeat work whose effects you can safely
repeat.

## Execute and inspect both histories

Resolve the external condition that caused `B` to fail without editing
`dag.py`. For example, the acceptance fixture uses a local marker file to let
`B` succeed; the marker is not part of the source. Execute with a new path:

```sh
flow rerun dag.py --from-db original.sqlite --task B --task C --db rerun.sqlite --workers 2
flow inspect --db original.sqlite
flow inspect --db rerun.sqlite
```

Use `--dry-run` **or** `--db`, not both. `--workers` is `1` (the default) or
`2`. Execution and target inspection return the ordinary task report with
the `rerun` lineage attached. Here only `B` and `C` execute in the new
incarnation. The original remains readable, including the original `B` failure
and the accepted `A` and `D` results. Neither inspection command needs the source
file or a running coordinator.

The equivalent SDK calls are:

```python
from flow_sdk import local

plan = local.rerun("dag.py", "original.sqlite", ["B", "C"], dry_run=True)
report = local.rerun("dag.py", "original.sqlite", ["B", "C"],
                     db="rerun.sqlite", workers=2)
```

Use either CLI or SDK execution for a given fresh target. Source drift, an
existing target, and PostgreSQL are refused. As with ordinary `run`, an
incomplete execution can still have accepted results. The SDK raises
`LocalRunIncomplete` with `.report` when it receives an incomplete report.
If execution exits without a usable report, inspect the target; do not assume
that no work ran or automatically submit again.

This path does not support code fixes, automatic selection expansion, chaining
from a linked rerun, resuming a linked target, artifacts, protected tasks, or
cross-host execution. For continuing eligible work in an original ordinary run, see
[ordinary resume](ordinary-resume.md).

## Verify the exact wheel

From the matching checkout, pass the composed wheel from outside it:

```sh
python3 -B tests/installed/ordinary_rerun.py /absolute/path/to/preview.whl
```

The journey installs offline in a fresh private venv and runs outside the
checkout. It checks CLI and SDK dry-run and execution, exact retained scalar
inputs and receipt identities, transitive failure-blocked work, source-free
inspection, and unchanged parent database bytes. Once-only task markers and a
passive import probe check that unselected tasks do not run, and that planning
and refusals do not import the DAG. PostgreSQL refusal needs no PostgreSQL server.
