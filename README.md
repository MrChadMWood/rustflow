# RustFlow

**Bring your own schedule and compute. RustFlow orchestrates the work inside it.**

Most orchestrators bundle three things: a scheduler that decides when work
starts, long-running servers where it executes, and the orchestration that
decides what runs next. RustFlow is only the orchestration. A scheduler you
already have provides the trigger and the machine: cron, a CI schedule, or a
cloud scheduler that starts a serverless or batch job. RustFlow starts inside
that compute, reads the workflow's state from its database, runs the tasks that
are due or unfinished, and exits when the work is done.

Nothing stays running between runs. The scheduled job repeats one command,
`rflow run`: if the last run ended early because the job reached its time
limit or the machine was reclaimed, the command continues it from the
accepted results instead of repeating them, and otherwise it starts the next
run.

- **Write plain Python functions.** Declare which task supplies a function
  argument. Your code returns values; RustFlow handles the handoff.
- **Runs on the machine you are given.** RustFlow is a Python package with its
  engine built in: no server, container or cluster to bring along. A local
  SQLite file and artifact directory are enough to try it. When runs start on
  different or short-lived machines, point them at a PostgreSQL deployment and
  an S3-compatible artifact store so the state outlives each machine.
- **See what happened after the runner exits.** Inspect successful results and
  pending, failed, or held tasks without importing the workflow. Resume
  eligible work using the original inputs. An uncertain attempt may stay held;
  resume does not mean every task is safe to repeat.

Read [why RustFlow](docs/get-started/why.md) for when it fits and when it does
not yet.

## Install

RustFlow is an **Alpha Preview for evaluation** on x86-64 and ARM64 Linux with
glibc 2.28 or newer and CPython 3.11, 3.12, 3.13 or 3.14; the ARM64 build has
been checked under emulation, not yet on ARM64 hardware. Install the prebuilt
wheel from the project's releases, or build it from source on an x86-64 or
ARM64 Linux host or in a container. The
[install guide](docs/get-started/install.md) has the requirements, the
download, build and install commands, and the checks.

## Try it: summarize a CSV and continue without rereading it

The [quickstart](docs/tutorials/first-workflow.md) walks through a small orders
report in one Python file. One task reads a CSV and returns the rows. A second
task takes those rows as a Python argument and totals the paid orders. Run the
file with Python, then stop a run after the first task, move the CSV aside, and
repeat the command: it continues the run using the result already saved by
RustFlow.

Once the preview wheel is installed and the quickstart files are in place:

```sh
python orders.py
rflow run orders.py --db stopped.sqlite --max-attempts 1
rflow inspect --db stopped.sqlite
mv orders.csv orders.csv.saved
rflow run orders.py --db stopped.sqlite
```

The first command prints the total, **4,000 cents**. The second deliberately
stops with the report task still pending, and the last one continues that run
to the same total. No PostgreSQL, containers, or cloud
credentials are needed for this example.

For a real public data source, [build a small World Bank ETL workflow](docs/tutorials/world-bank-etl.md):
fetch population estimates, normalize the rows, and write a CSV. You can stop
after the API request and finish from the saved response.

## Learn more

- [Concepts](docs/get-started/concepts.md): tasks, DAGs, runs, assets, lineage,
  catalogs and store backends.
- Guides: [write Python tasks](docs/runbooks/local-python-tasks.md),
  [author a DAG in YAML](docs/runbooks/yaml-dag.md),
  [resume a run](docs/runbooks/resume.md) and
  [resolve a held task](docs/runbooks/held-task.md).
- [Shared deployments](docs/runbooks/shared-deployments.md) for several
  workers on one PostgreSQL database.
- [Glossary](docs/reference/glossary.md) and
  [command-line reference](docs/reference/cli/index.md).
- [Roadmap](docs/roadmap.md) for what the first beta adds, and
  [development status](STATUS.md) for what has been verified.

## Contribute

Start with the [documentation](docs/index.md) and
[contribution guide](CONTRIBUTING.md). AI has been used extensively in the
implementation, architecture, tests, and documentation under human direction.
Independent reviews and reproducible findings are welcome.

See [LICENSE](LICENSE) and [NOTICE.md](NOTICE.md) for licensing and attribution.
