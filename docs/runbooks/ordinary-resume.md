# Resume an ordinary DAG after local runner loss

Use the composed Linux CPython preview wheel with ordinary resume support.
For a database copy rather than a runner restart, follow
[local database recovery](ordinary-recovery.md).
For a run with configured task placement, use the
[placement-specific resume procedure](ordinary-placement.md).
This runbook uses SQLite. For a dedicated local PostgreSQL database over a
Unix socket, follow the [connection setup](postgres-preview.md#install-run-and-inspect)
and use `--postgres` instead of `--db run.sqlite` on every command. Keep the
original trusted source bytes, store, working directory, and task dependencies.

## Inspect and continue the retained run

Start an ordinary DAG with `flow run dag.py --db run.sqlite`, using a fresh
store. No `retry=` policy is needed for continuation. A new run registers the
whole bounded DAG before any task dispatch. If setup was interrupted before
registration, the store can be empty: there is no run to resume. Use a new
fresh store for a new `run`; do not adopt or patch incomplete state.

After the original coordinator exits, read the retained report:

```sh
flow inspect --db run.sqlite
```

Inspection does not need `dag.py`, import any source, or dispatch tasks. A
`pending` row by itself does not prove the body has never started: an in-flight
claim can also appear as `pending`. Do not use inspection to infer that a body
stopped or that an external effect did or did not happen.

With the exact original source available, continue the same run:

```sh
flow resume dag.py --db run.sqlite --workers 1
flow inspect --db run.sqlite
```

- Eligible queued work runs, including branches unrelated to an unresolved
  hold or failure. A consumer gets the already accepted predecessor values,
  including exact `False`, `None`, and signed 64-bit integers. Successful tasks
  do not rerun.
- Held or terminally failed tasks do not rerun; tasks requiring their success
  stay blocked. A hold fences native acceptance, not physical execution or
  external effects. See [named cancellation](ordinary-cancel.md).
- `resume` returns `0` if all tasks succeeded, `1` with a usable report if the
  run is incomplete, or `2` on refusal. An incomplete report can still include
  new successes. Changed source is refused before worker registration or task
  dispatch, even if its static declarations match. Do not use `resume` for a
  code fix or a new revision.

For a linked target created by `flow rerun`, use
[`flow resume-linked`](ordinary-rerun.md#continue-a-linked-target-after-runner-exit)
instead. Ordinary `resume` deliberately refuses linked targets.

For an [ordinary scalar YAML run](ordinary-yaml.md), keep the exact original
implementation **and** manifest bytes. Use
`flow resume tasks.py --yaml dag.yaml --db run.sqlite` or add `yaml="dag.yaml"`
to the SDK call below. A change in either file is refused by the same native
plan check before task dispatch, even if the displayed graph is unchanged.
This does not enable YAML with placement, artifacts, deferral or linked repair.

The SDK equivalent is `flow_sdk.local.resume("dag.py", db="run.sqlite", workers=1)`
or `flow_sdk.local.resume("dag.py", postgres=True, workers=1)`. It returns the
report on success, raises `LocalRunIncomplete` with `.report` on an incomplete
run, and raises `LocalCommandError` on native refusal. A [classified retry](ordinary-retry.md)
is a separate opt-in policy; this journey does not depend on it. SQLite
[selected rerun](ordinary-rerun.md) is a separate command that creates a linked
revision rather than changing this one. Hold resolution, protected operations,
and cross-host continuation are out of scope.

## Verify the exact wheel

From the matching checkout, pass the composed wheel from outside the checkout:

```sh
python3 -B tests/installed/ordinary_resume.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_resume.py /absolute/path/to/preview.whl --postgres
```

Both invocations install offline in fresh venvs and run outside the checkout.
The PostgreSQL variant starts its own socket-only PG16 server from the cached
`postgres:16.4` Docker image. The test requires Linux procfs and PID file descriptor
support. Its one-worker fixture gates a running body, requests a hold through
public `flow cancel`, and kills only the installed native coordinator before
releasing the gate. The body's late marker demonstrates that cancellation and
coordinator exit did **not** physically stop it. This is controlled test setup,
not a production recovery procedure.

The test checks Python CLI, YAML CLI, and YAML SDK continuation in separate
runs. It checks the complete task report after exit, read-only source-free
inspection, independent Python and manifest byte changes refused without store
or task mutations, exact predecessor inputs, and once-only markers. Both the
never-started consumer and an unrelated queued root succeed on resume; the
held and failed branches stay blocked where they require success. The test
does not inject any graph, claim, hold, or completion records into the database.
