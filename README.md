# RustFlow

**Run Python data workflows from short-lived processes. The state lives in the database, not in a service.**

RustFlow keeps a workflow's state in a database: accepted results, pending and
held tasks, and schedule decisions. Any process that can start `python` or
`flow` can pick the workflow up, check what the last run left, run whatever is
due or unfinished, and exit. Nothing stays running between runs.

That suits work started by a scheduler you already have, such as cron, a CI
schedule or a scheduled cloud batch job, as well as runs from a terminal. If a
run stops because a job hit its time limit, a host was reclaimed or a task
failed, the next run continues from the accepted results instead of fetching
them again.

- **Write plain Python functions.** Declare which task supplies a function
  argument. Your code returns values; RustFlow handles the handoff.
- **Start with SQLite, share with PostgreSQL.** A local database file and
  artifact directory are enough to try it. When runs start on different or
  short-lived machines, point them at a PostgreSQL deployment and an
  S3-compatible artifact store instead.
- **See what happened after the runner exits.** Inspect successful results and
  pending, failed, or held tasks without importing the workflow. Resume
  eligible work using the original inputs. An uncertain attempt may stay held;
  resume does not mean every task is safe to repeat.

Read [why RustFlow](docs/get-started/why.md) for when it fits and when it does
not yet.

## Install

RustFlow is an **Alpha Preview for evaluation** on x86-64 Linux with glibc and
CPython 3.13 or 3.14. Today you build the wheel from source with the pinned Rust
toolchain; a prebuilt wheel download is coming. The
[install guide](docs/get-started/install.md) has the requirements, the build
and install commands, and the checks.

## Try it: summarize a CSV and resume without rereading it

The [quickstart](docs/tutorials/first-workflow.md) walks through a small orders
report in one Python file. One task reads a CSV and returns the rows. A second
task takes those rows as a Python argument and totals the paid orders. Run the
file with Python, then stop a run after the first task, move the CSV aside, and
resume using the result already saved by RustFlow.

Once the preview wheel is installed and the quickstart files are in place:

```sh
python orders.py
flow run orders.py --db stopped.sqlite --max-attempts 1
flow inspect --db stopped.sqlite
mv orders.csv orders.csv.saved
flow resume orders.py --db stopped.sqlite
```

The first command prints the total, **4,000 cents**. The second deliberately
stops with the report task still pending, and the resumed report has the same
total. No PostgreSQL, containers, or cloud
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
