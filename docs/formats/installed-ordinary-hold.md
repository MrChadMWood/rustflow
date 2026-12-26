# Installed ordinary task hold after worker loss

When a trusted Python task exits without sending a usable worker reply, the
ordinary runner cannot infer whether the task did work. It reports the task as
`held`, with no accepted value. A task that requires its result is `blocked`;
unrelated work can still succeed. The CLI returns exit 2 for the runtime error
even when it emits a version-1 report. This is not an accepted task failure.

An installed `rflow inspect` reads the same report after the run process exits,
without the DAG source, and returns exit 0 if the report is readable. It does
not rerun tasks or release the hold. Submitting `rflow run` again against the
same store continues the held run without repeating the held task; it starts
no new run. A hold is not evidence of external
finality or permission to start the work in a new store.

## Check a built wheel

From the product root on Linux, using CPython compatible with the wheel:

```sh
TMPDIR=/tmp/opencode python3 -B tests/installed/ordinary_hold.py /absolute/path/to/preview.whl
```

The check installs the wheel offline into a fresh venv outside the checkout.
It runs an ordinary DAG with two workers using `rflow run SOURCE --db PATH
--workers 2`. The lost body appends and syncs an effect marker, then calls
`os._exit` before the worker can send a result. A peer with no DAG dependency
uses the marker's file lock to ensure it completes after that child exits.
The check verifies the expected report and effect counts, attempts a same-store
run with valid source, then deletes the DAG and uses `rflow inspect --db PATH`
from a separate process and directory. It compares the reports, effect markers
and SQLite contents (excluding rebuildable shared-memory bookkeeping and an
empty WAL sidecar).

With the G2 PostgreSQL preview wheel and a cached PostgreSQL 16 Docker image:

```sh
TMPDIR=/tmp/opencode python3 -B tests/installed/ordinary_hold.py /absolute/path/to/preview.whl --postgres
```

This variant uses the disposable server helper from the installed PostgreSQL
journey, with its own dedicated database and an environment DSN pointing to
an absolute local Unix socket. It does not use a caller's DSN or database. It
exercises `rflow run SOURCE --postgres --workers 2` and `rflow inspect --postgres`
and compares logical database dumps across refusal and inspection. Every
renewal of the lost body was acknowledged, so no completion is unconfirmed.
As on SQLite, the worker leaves the fence to lease expiry, finishes the
independent task, and the run returns the same exit 2 report. A PostgreSQL
exchange that is not acknowledged instead exits 2 without a report; the
`postgres_preview.py --renewal` journey covers that case.

This check covers abrupt loss of the task subprocess while the runner is alive.
It does not test loss of the runner or database, lease expiry after runner loss,
restoration, cancellation, recovery decisions, safe retry, or exactly-once
external effects.
