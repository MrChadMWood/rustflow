# Roadmap

RustFlow is an **Alpha Preview**. This page says what works now, what the first
beta adds, and what RustFlow does not plan to do. It gives no dates: each item
ships when it works end to end in the installed package.

## Available in the Alpha Preview

- Python tasks and DAGs, written with `@task` or in YAML, run from the `flow`
  command or the `flow_sdk.local` Python API.
- Accepted task results are kept in a local SQLite database. `flow resume`
  continues a stopped run without running finished tasks again.
- Explicit retries, selected reruns, cancellation, and a held state for a task
  whose outcome is uncertain, instead of a silent repeat.
- Passing Python values between tasks, with built-in JSON, trusted pickle or
  your own codec.
- Asset declarations and materialization of selected assets.
- A PostgreSQL deployment shared by workers on several machines, with task
  groups and worker eligibility.
- Inspection of runs, plans and limits without importing your workflow code,
  and a static catalog that works with RustFlow stopped.
- CPython 3.11, 3.12, 3.13 and 3.14 on x86-64 Linux with glibc.

The [command-line](reference/cli/index.md) and
[Python SDK](reference/python-sdk.md) references list the exact interface, and
[diagnostics](reference/diagnostics.md) lists the feature combinations that are
refused today.

## Planned for the first beta

- **One execution engine for every task.** Plain tasks, schedules, sensors,
  checks, backfills, mappings and maintenance run through the same native task
  lifecycle, so the feature combinations refused today work together.
- **Python objects across machines.** A downstream task receives the value
  its upstream task returned, also after a restart or on another worker, with
  shared storage on PostgreSQL and S3-compatible object stores. Codecs say
  what they preserve and refuse values they cannot round-trip.
- **Shared PostgreSQL operation as the normal path.** Multiple workers claim
  tasks concurrently, recover lost attempts and drain cleanly.
- **Data-platform features on the same engine.** Partitions and mappings,
  multi-asset tasks, resources and I/O handlers, checks, schedules, sensors,
  bounded backfills, capture of external sources and ordered consumption.
- **Protected operations.** A task with external effects that must not repeat
  keeps its admission history and a recovery hold until an operator resolves
  it. Other work keeps running.
- **Lineage and catalog.** Standard OpenLineage events, and a searchable asset
  and run catalog that reads a stopped deployment.
- **One-command install.** A prebuilt wheel published as a release download,
  so you no longer need to build from source.
- **One command for a scheduled job.** A job that a scheduler starts can run
  the same command every time: it continues the unfinished run of the
  workflow if there is one and starts a new run only when there is not, so the
  job needs no knowledge of what the last run left.
- **Commodity Linux machines.** Wheels for x86-64 and ARM64 (aarch64) Linux,
  including the hosts serverless and batch services provide.

## After the first beta

- A comparison with other orchestrators that includes measurements, taken on
  the final engine with a published, repeatable method. The current
  [comparison](compare.md) shows code only.

## Not planned

- An always-on server that you must run before your first task.
- Exactly-once guarantees for arbitrary external systems. RustFlow keeps at
  most one accepted result per task and holds uncertain attempts; whether a
  side effect in another system repeats depends on that system.
- Assigning assets to particular workers. Workers choose tasks by eligibility
  and task groups.
- A custom Python interpreter, SQLite build or file system as a requirement.
