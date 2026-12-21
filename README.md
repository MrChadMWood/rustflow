# RustFlow

**Run Python data workflows locally. Keep the work that already finished.**

RustFlow is for jobs that have outgrown a single script but don't need an
always-running orchestration service. If an extract step has already accepted
its result, you can stop the runner and come back later to finish the downstream
work without fetching that result again.

- **Write plain Python functions.** Declare which task supplies a function
  argument. Your code returns values; RustFlow handles the handoff.
- **Start with SQLite.** The local runner uses a persistent database and, for
  managed objects, a local artifact directory. You don't need a server to try it.
- **See what happened after the runner exits.** Inspect successful results and
  pending, failed, or held tasks without importing the workflow. Resume
  eligible work using the original inputs. An uncertain attempt may stay held;
  resume does not mean every task is safe to repeat.

Read [why RustFlow](docs/get-started/why.md) for when it fits and when it does
not yet.

## Install

RustFlow is an **Alpha Preview for evaluation** on x86-64 Linux with glibc and
CPython 3.13 or 3.14. Today you build the wheel from source with the pinned Rust
toolchain; a prebuilt wheel download is coming.

```sh
git clone https://github.com/MrChadMWood/rustflow.git
cd rustflow
build_dir=$(mktemp -d)
python3.14 -B tools/build_local_preview.py --out-dir "$build_dir" --jobs 2
python3.14 -m venv "$HOME/rustflow-venv"
. "$HOME/rustflow-venv/bin/activate"
python -m pip --isolated install --no-index --no-deps "$build_dir"/*.whl
flow --version
```

The [install guide](docs/get-started/install.md) lists the requirements and
checks.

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
