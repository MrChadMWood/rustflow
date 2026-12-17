# Cancel one ordinary preview task

Use the installed Linux CPython preview wheel with ordinary cancellation support.
Select the **existing** store for the run and the **exact** task name shown by
`flow inspect`. Neither command needs the DAG source or a running RustFlow
process. For SQLite, use the path to the existing database:

```sh
flow inspect --db /path/to/run.sqlite
flow cancel transform --db /path/to/run.sqlite
flow inspect --db /path/to/run.sqlite
```

For local PostgreSQL, use the same connection environment as the original run
([Unix-socket setup](postgres-preview.md#install-run-and-inspect)):

```sh
flow inspect --postgres
flow cancel transform --postgres
flow inspect --postgres
```

The Python equivalents are `flow_sdk.local.cancel("transform", db="/path/to/run.sqlite")`
and `flow_sdk.local.cancel("transform", postgres=True)`. Select exactly one
backend. The command refuses an absent preview run or unknown task rather than
creating a store or adding a task.

### Configured built-in JSON tasks

The same command cancels one task in a configured built-in JSON v1 DAG on
SQLite or dedicated local PostgreSQL with a same-host CAS. Cancel and inspect
use retained native metadata and work with the source, placement file, and
CAS unavailable. Acknowledgements have the same meanings below. Cancellation
preserves accepted predecessor receipts and bytes, as well as the original
attempt's worker, placement revision, and any recorded retry time.

To continue independent work, [replace the cohort](ordinary-placement.md#activate-placement)
with the current `expected_revision`, exact source and task requirements, and
the original CAS. Replacement verifies the accepted bytes required by
remaining work and preserves the cancellation even after the old retry time
passes. The old worker can still reach its return; its cancelled fence cannot
accept that result. SQLite can reject the lease refresh before object
publication; configured PostgreSQL can reject the completion itself. Inspect
the retained hold in either case.

### Configured stock named JSON consumers

On local SQLite and dedicated Unix-socket PostgreSQL, use the same `cancel`
command for a pending scalar consumer in a configured stock named JSON graph.
Select the exact task name, not its input slot. Cancellation and inspection
need neither the authoring files, the placement file, nor the local CAS.
A consumer retained offline can be cancelled even though its declared
profile is compatible. The acknowledgement is `cancelled_before_dispatch`;
repeating it leaves the consumer at epoch zero with no attempt or receipt.

With the exact original plan and compatible replacement policy, other tasks
can still finish. The cancelled consumer stays cancelled, and accepted
producer and sibling receipts are preserved. This pre-dispatch route makes
no assertion about physical stop. Once the producer and independent sibling
have succeeded, a configured fanout with exactly one epoch-zero cancellation
qualifies for [passive recovery](ordinary-recovery.md#passive-recovery-of-configured-named-json).

## Interpret the acknowledgement

A successful call acknowledges the native decision, for example:

```json
{"version":1,"task":"transform","disposition":"held"}
```

| Disposition | What happened |
| --- | --- |
| `cancelled_before_dispatch` | The task was not dispatched and will not start. Inspect reports `cancelled`. |
| `held` | The task has prior dispatch history. Inspect reports `held`; RustFlow will not accept a late result or rearm a cancelled scheduled retry on exact `resume`. |
| `already_accepted` | Acceptance won. The existing outcome is unchanged. |

Tasks that require success from a cancelled or held task are reported as
`blocked`. Work that does not depend on it can still complete. Cancellation
does not kill a running body or undo its effects. The body may finish after
the acknowledgement, with external effects still present even though no late
value is accepted. The original `flow run` can exit `2` when its late result
is refused; inspect the retained report to distinguish a hold from an outcome.

If the CLI exits with an error, its acknowledgement is lost, or the SDK
raises `LocalCommandError`, **inspect the same store**. Not receiving an
acknowledgement does not establish that cancellation failed to commit. Neither
a hold nor a read failure is permission to rerun. This preview does not expose
physical stop, hold release, deliberate repeat, protected cancellation,
restore, or cross-host cancellation workflows.

## Cancel the whole run

To stop the rest of an ordinary scalar preview run, record a run-wide intent
on the same store:

```sh
flow cancel --run --db /path/to/run.sqlite
flow cancel --run --postgres
```

The SDK equivalent is `flow_sdk.local.cancel_run(db=...)` or
`cancel_run(postgres=True)`. One native transaction records the intent and
applies the per-task decision above to every task. A task that never
started will not start. A completion that was already accepted is kept. A
dispatched task is held. After the intent, no task in the run can be
claimed or become ready again. The acknowledgement lists each task's winner:

```json
{"version":1,"scope":"run","outcome":"partially_completed","tasks":{"extract":"already_accepted","load":"cancelled_before_dispatch","transform":"cancelled_before_dispatch"}}
```

| Outcome | Meaning |
| --- | --- |
| `cancelled` | No task had been dispatched. This is the only completed cancellation. |
| `partially_completed` | Some completions won before the intent. Every other task never started. |
| `already_completed` | Every task had already been accepted. |
| `unresolved` | At least one dispatched task is held. Its body might still be running or might have had effects. |

`flow inspect` adds the same `cancellation` object, with `scope`, `outcome`
and `tasks`, beside the per-task report. The original `flow run` reports
only per-task outcomes and exits nonzero unless every task had been accepted.
A run that has a winning completion or a held dispatch is never reported as
`cancelled`.
Repeating `cancel --run`, or cancelling a single task afterwards, returns the
same winners and changes nothing. A task-level `exclusion_released`
disposition appears only in run reports. As with single-task cancellation,
an error or a lost acknowledgement does not prove the intent failed to
commit: inspect the store.

Run-wide cancellation covers the unconfigured scalar preview graph on SQLite
(format 99 and later) and dedicated PostgreSQL. It refuses a store holding invocations
outside the listed preview tasks, such as private named-return tasks, rather
than leave any of them runnable. It neither stops bodies nor releases holds.


## Verify the exact wheel

Run the installed journey from the matching checkout with Linux CPython
compatible with the composed wheel:

```sh
python3 -B tests/installed/ordinary_cancel.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_cancel.py /absolute/path/to/preview.whl --postgres
```

Each invocation installs the wheel offline in a fresh virtual environment
outside the checkout. The PostgreSQL path requires a cached `postgres:16.4`
Docker image and uses a disposable socket-only PostgreSQL 16 server, not your
database. Bounded file barriers order cancellation before dispatch and before
a running body returns. The test checks independent acceptance, immutable
accepted outcomes, late-result fencing despite a real effect, and exact resume
after a cancelled retry's original deadline. It also discards one cancellation
acknowledgement by making its output unwritable and checks the durable hold
with source-free inspection rather than repeating the command.

For configured JSON, also run:

```sh
python3 -B tests/installed/ordinary_placed_json_cancel.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_placed_json_cancel.py /absolute/path/to/preview.whl --postgres
```

This fixture removes access through the original source, placement and CAS
paths during cancellation. It checks that ready and retry-waiting targets
cannot dispatch after replacement, that missing or changed required bytes refuse
replacement, and that the new cohort accepts independent work from the exact
original predecessor while the cancelled body is still running. The installed
fixture was verified on stock SQLite format 83 and cached PostgreSQL 16.4.

To race cancellation against the return and acceptance of a running body,
run:

```sh
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --cancel-race
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --cancel-race --postgres
```

Each iteration uses a fresh store. It starts `flow cancel` at a different offset
from the body's release, and both winners occur. Each acknowledgement matches
the retained state. With `already_accepted`, the result and its dependent
succeed. With `held`, the result has no receipt and the dependent is blocked.
The original run exits nonzero, and any report it prints shows the hold. A dispatched task is never
acknowledged or reported as `cancelled`. A repeated `cancel` returns the same
disposition and changes nothing.

To race a run-wide intent against a running body's acceptance, while an
accepted root, a never-started dependent and a queued independent task exist,
run:

```sh
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --run-cancel-race
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --run-cancel-race --postgres
```

Both winners for the dispatched task occur. Every task's disposition agrees
with the retained receipts, attempts and body effects, and the acknowledged
and inspected run outcome is the only truthful one for those winners. It is
never `cancelled` because a completion already won. Repeat CLI, SDK and
per-task cancellation return the same winners without changing the store.

The named cancellation cases use both Python and YAML:

```sh
python3 -B tests/installed/ordinary_named_fanout.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_postgres_named_json.py /absolute/path/to/preview.whl --image postgres:16.4
```
