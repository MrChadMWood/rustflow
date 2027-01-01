# Roadmap

RustFlow is an **Alpha Preview**. This page says what works now, what the first
beta adds, and what RustFlow does not plan to do. It gives no dates: each item
ships when it works end to end in the installed package.

## Available in the Alpha Preview

- Python tasks and DAGs, written with `@task` or in YAML, run from the `rflow`
  command or the `rflow.local` Python API.
- Accepted task results are kept in a local SQLite database. Running the same
  `rflow run` command again continues a stopped run without running finished
  tasks again, so a scheduled job can run one command every time.
- Explicit retries, selected reruns, cancellation, and a held state for a task
  whose outcome is uncertain, instead of a silent repeat.
- Passing Python values between tasks, with built-in JSON, trusted pickle or
  your own codec.
- Asset declarations and materialization of selected assets.
- A PostgreSQL deployment shared by workers on several machines, with task
  groups and worker eligibility.
- Projects (`rflow_project.yml`) applied to a SQLite or PostgreSQL target,
  whose workers evaluate schedules, triggers on other flows' runs, sensors
  (`@sensor` functions that start runs when they find new data), recovery
  evaluators and backfill campaigns over schedule ticks or key lists. Asset
  checks with severities are recorded on each run of such a target.
  Partition domains are declared and listed (`rflow partitions`); tasks
  that run per partition key are not in the SDK yet.
- Inspection of runs, plans and limits without importing your workflow code,
  and a static catalog that works with RustFlow stopped. The catalog's web UI
  is the opt-in `rflow-ui` distribution, installed with `rflow[ui]` or
  `rflow[all]`; without it an export writes its data only. See
  [choose what to install](learn/choose-what-to-install.md).
- CPython 3.11, 3.12, 3.13 and 3.14 on x86-64 and ARM64 (aarch64) Linux with
  glibc 2.28 or newer. The ARM64 build is checked under emulation, not yet on
  ARM64 hardware.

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
- **One-command install.** Prebuilt `rflow` and `rflow-ui` wheels published as
  release downloads, so `pip install "rflow[all]"` replaces the build from
  source.
- **ARM64 hardware verification.** The ARM64 wheel run on real ARM64
  machines, including the hosts serverless and batch services provide.

## After the first beta

- A comparison with other orchestrators that includes measurements, taken on
  the final engine with a published, repeatable method. The current
  [comparison](about/compare.md) shows code only.

## Not planned

- An always-on server that you must run before your first task.
- Exactly-once guarantees for arbitrary external systems. RustFlow keeps at
  most one accepted result per task and holds uncertain attempts; whether a
  side effect in another system repeats depends on that system.
- Assigning assets to particular workers. Workers choose tasks by eligibility
  and task groups.
- A custom Python interpreter, SQLite build or file system as a requirement.
