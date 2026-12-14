# RustFlow

**Run Python data workflows locally. Keep the work that already finished.**

RustFlow is for jobs that have outgrown a single script but don't need an
always-running orchestration service. If an extract step has already accepted
its result, you can stop the runner and come back later to finish the downstream
work without fetching that result again.

- **Write ordinary Python functions.** Declare which task supplies a function
  argument. Your code returns values; RustFlow handles the handoff.
- **Start with SQLite.** The local runner uses a persistent database and, for
  managed objects, a local artifact directory. You don't need a server to try it.
- **See what happened after the runner exits.** Inspect successful results and
  pending, failed, or held tasks without importing the workflow. Resume
  eligible work using the original inputs. An uncertain attempt may stay held;
  resume does not mean every task is safe to repeat.

## Try it: summarize a CSV and resume without rereading it

The [quickstart](docs/tutorials/first-workflow.md) walks through a small orders
report. One Python task reads a CSV and returns the rows. A second task takes
those rows as a Python argument and totals the paid orders. Stop after the first
task, move the CSV aside, and resume using the result already saved by RustFlow.

Once the preview wheel is installed and the quickstart files are in place:

```sh
flow run orders.py --db orders.sqlite --artifact-root "$PWD/artifacts" --max-attempts 1
flow inspect --db orders.sqlite
mv orders.csv orders.csv.saved
flow resume orders.py --db orders.sqlite --artifact-root "$PWD/artifacts"
```

The first command deliberately stops with the report task still pending. The
resumed report totals **4,000 cents**. No PostgreSQL, containers, or cloud
credentials are needed for this example.

For a real public data source, [build a small World Bank ETL workflow](docs/tutorials/world-bank-etl.md):
fetch population estimates, normalize the rows, and write a CSV. You can stop
after the API request and finish from the saved response.

## What you can use today

RustFlow is an **Alpha Preview for evaluation**. The quickstart builds or
installs a matching preview wheel on x86-64 Linux with glibc and ordinary
CPython 3.13 or 3.14. Use the [local workflow guide](docs/runbooks/local-preview.md)
for supported task and artifact options, the
[YAML guide](docs/runbooks/ordinary-yaml.md) for declarative authoring, or the
[local PostgreSQL guide](docs/runbooks/postgres-preview.md) for a dedicated
database over a Unix socket.

Independently hosted workers, shared versioned storage, and the broader
data-platform workflows are part of the
[initial beta scope](docs/architecture/initial-release.md). See
[development status](STATUS.md) for what has actually been verified.

## Contribute

Start with the [documentation](docs/index.md) and
[contribution guide](CONTRIBUTING.md). AI has been used extensively in the
implementation, architecture, tests, and documentation under human direction.
Independent reviews and reproducible findings are welcome.

See [LICENSE](LICENSE) and [NOTICE.md](NOTICE.md) for licensing and attribution.
