# Local workflow guide

This Linux preview runs a static DAG of Python tasks on one machine
using native SQLite and local workers (`--workers` takes 1 to 64 concurrent
task bodies, or 1 or 2 for a plan that uses a feature the execution engine
does not run yet). Use a wheel that matches your Linux platform and CPython
interpreter. This is a bounded preview;
[Feature status](../reference/feature-status.md) says what is available
and what is planned.

## Install and run outside the checkout

Set `wheel` to the path of the composed preview wheel and `repo` to the path of
the matching source checkout. The checkout supplies the example, not any runtime
imports. Use a CPython installation with `venv` and `pip` available.

```sh
wheel=/absolute/path/to/preview.whl
repo=/absolute/path/to/rustflow
work=$(mktemp -d)
cd "$work"
unset PYTHONPATH PYTHONHOME
python3 -m venv .venv
. .venv/bin/activate
python -m pip --isolated install --no-index "$wheel"
rflow --help
cp "$repo/examples/local_preview/scalars.py" ./scalars.py
rflow run scalars.py --db run.sqlite --workers 2
```

A database can hold many runs: `rflow run` starts a new run in it when no
run of the same source is unfinished, and earlier runs keep their results. The example at
`examples/local_preview/scalars.py` defines `disabled`, `empty`,
and `total`. The first two succeed with `false` and `null` in JSON. `total`
checks that its Python inputs are exactly `False` and `None`, then succeeds with
`42`. Neither `False` nor `None` is a failure or missing result.

Once `rflow run` has returned and its local workers have stopped, move the input
file aside and inspect the database from a separate command:

```sh
mv scalars.py saved-scalars.py
rflow inspect --db run.sqlite
```

Inspect reads retained state without loading the source, starting workers, or
rerunning task bodies. SQLite may create empty WAL and shared-memory sidecars
for read coordination; inspection does not change the retained results.
Running `rflow run` against `run.sqlite` again continues the run if it is
unfinished and otherwise starts a second run; `rflow run --new-run` always
starts one. Once the database holds several runs, `inspect`, `resume` and `cancel` need
`--run-id NAME` to choose one; without it they refuse with
`ENGINE_RUN_REQUIRED` and list the newest runs first.
`rflow runs list --db run.sqlite` lists them all. `rflow resume` continues a run
of the same plan without rerunning the tasks that succeeded.

## How-to pages

| Page | What it covers |
| --- | --- |
| [Write and inspect Python tasks](local-python-tasks-details.md) | Declare tasks with `@task`, pass values and Python objects between them, and read attempt history. |
| [Run workers on a shared deployment](../guides/deploy/shared-deployment.md) | Submit runs to one PostgreSQL deployment and run them with `rflow worker` on several nodes. |
| [Materialize assets](local-materialize.md) | Store bounded bytes and materialize declared assets with `rflow materialize`. |
| [Record, restore and select assets](local-asset-records.md) | Record declared assets during a run, restore missing bytes and select declared keys. |
| [Limits, environment and verification](local-limits.md) | What the local preview supports, which versions were tested, process and resource controls, and how to verify an installed wheel. |
| [Capture source data](local-captures.md) | Retain completed source polls and sealed captures, and deliver them to destinations. |
| [Supply captured data and assess freshness](local-capture-freshness.md) | Pass an accepted landing to a DAG and assess how recent a capture is. |
| [Poll source snapshots](local-polls.md) | Poll sealed orders snapshots, repair a missing landing and schedule polls. |
| [Bind partition windows](local-windows.md) | Bind sparse, civil or registered partition windows to a SQLite DAG and publish mapped days. |
| [Run backfill campaigns](local-backfills.md) | Run, repair and restore fixed UTC daily backfill campaigns. |
| [Schedule tasks](local-schedules.md) | Run tasks daily, weekly, monthly or hourly, wake schedules from an external timer and backfill retained occurrences. |
| [Replay OpenLineage segments](local-openlineage.md) | Ingest OpenLineage events written by other tools and read sealed objects from S3-compatible storage. |
| [Browse catalogs](local-catalogs.md) | Export static catalogs of runs, assets and lineage that work with the engine stopped. |
| [Trace inputs and ancestry](local-ancestry.md) | Trace the supplied inputs of accepted tasks and publish exact ancestry. |
| [Export run history](local-history.md) | Export retained SQLite and PostgreSQL history and inspect archives. |
| [Pack and inspect history batches](local-history-packs.md) | Pack acknowledged history, read it back and serve it in the managed catalog. |
