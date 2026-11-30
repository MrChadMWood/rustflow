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
physical stop, hold release, deliberate repeat, protected or run-wide
cancellation, restore, or cross-host cancellation workflows.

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
