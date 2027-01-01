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

Read [why RustFlow](docs/learn/why.md) for when it fits and when it does
not yet.

## Install

RustFlow is an **Alpha Preview for evaluation** on x86-64 and ARM64 Linux with
glibc 2.28 or newer and CPython 3.11, 3.12, 3.13 or 3.14; the ARM64 build has
been checked under emulation, not yet on ARM64 hardware. No release has been
published yet: build the wheel from source on an x86-64 or ARM64 Linux host
or in a container. The [install guide](docs/learn/install.md) has the
requirements, the build and install commands, and the checks.

## Try it: summarize a CSV and continue without rereading it

The [tutorial](docs/learn/tutorial/index.md) starts with a small orders
report in one Python file. One task reads a CSV and returns the rows. A second
task takes those rows as a Python argument and totals the paid orders. Run the
file, then stop a second run after the first task, move the CSV aside, and
repeat the command: it continues the run using the result already saved by
RustFlow.

Once the wheel is installed and the files of the tutorial's
[first step](docs/learn/tutorial/first-flow.md) are in place:

```sh
rflow run orders.py --db run.sqlite
rflow run orders.py --db run.sqlite --new-run --max-attempts 1
mv orders.csv orders.csv.saved
rflow run orders.py --db run.sqlite
```

The first command runs both tasks and prints the run as JSON, with the total
of the paid orders. The second deliberately stops a new run with the report
task still pending, and the last one continues that run to the same total
although the CSV is gone. No PostgreSQL, containers, or cloud credentials are
needed for this example. Ten more short steps take the same flow to a
scheduled project on PostgreSQL with several workers.

For a real public data source, [build a small World Bank ETL workflow](docs/learn/examples/world-bank-etl.md):
fetch population estimates, normalize the rows, and write a CSV. You can stop
after the API request and finish from the saved response.

## Learn more

- [Concepts](docs/concepts/index.md): tasks, DAGs, runs, assets, lineage,
  catalogs and store backends; [how a run executes](docs/concepts/execution.md)
  and [what RustFlow guarantees](docs/concepts/guarantees.md).
- [Trade-offs and when not to use RustFlow](docs/concepts/trade-offs.md),
  [performance](docs/concepts/performance.md) and a
  [comparison with other tools](docs/about/compare.md).
- Guides: [write Python tasks](docs/guides/author/tasks.md),
  [author a DAG in YAML](docs/guides/author/yaml.md),
  [resume a run](docs/guides/run/resume.md) and
  [resolve a held task](docs/guides/run/held-task.md).
- [Shared deployments](docs/guides/deploy/shared-deployment.md) for several
  workers on one PostgreSQL database.
- [Glossary](docs/reference/glossary.md) and
  [command-line reference](docs/reference/cli/index.md).
- [Feature status](docs/reference/feature-status.md) for what is available,
  what still runs on the earlier implementation and what is planned, and
  [development status](STATUS.md) for what has been verified.

## Contribute

Start with the [documentation](docs/index.md) and
[contribution guide](CONTRIBUTING.md). AI has been used extensively in the
implementation, architecture, tests, and documentation under human direction.
Independent reviews and reproducible findings are welcome.

See [LICENSE](LICENSE) and [NOTICE.md](NOTICE.md) for licensing and attribution.
