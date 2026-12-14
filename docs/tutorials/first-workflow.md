# Run and resume your first RustFlow workflow

Read a small orders export, stop after RustFlow saves the rows, and finish the
report in a new runner after the CSV is gone. This tutorial uses the installed
Alpha Preview, SQLite, and local artifact files. It needs no server.

## Install the preview

Use x86-64 Linux with glibc and ordinary, GIL-enabled CPython 3.13 or 3.14 with
`venv` and `pip`. Use the same Python minor version for the wheel and the
installation. The commands below use `python3.13`; use `python3.14` throughout
if that's your interpreter.

If you already have a matching RustFlow preview wheel, set `wheel` to its
absolute path and skip the build:

```sh
wheel=/absolute/path/to/rustflow_local_preview-...-cp313-none-linux_x86_64.whl
```

Otherwise, build a development preview wheel from a clean checkout. This
requires Git, the pinned Rust toolchain, a C toolchain and linker, and access
to the locked Cargo dependencies. Add `--offline` if they are already cached.
If you have the repository locally, start at `build_dir=...` from its root.

```sh
git clone https://github.com/MrChadMWood/rustflow.git
cd rustflow
build_dir=$(mktemp -d)
python3.13 -B tools/build_local_preview.py --out-dir "$build_dir" --jobs 2
wheel=$(find "$build_dir" -maxdepth 1 -name '*.whl' -print)
```

Work in a fresh directory outside the source checkout, on persistent local
storage. Create a new directory each time you start the tutorial.

```sh
work=$(mktemp -d "$HOME/rustflow-orders.XXXXXX")
cd "$work"
unset PYTHONPATH PYTHONHOME
python3.13 -m venv .venv
. .venv/bin/activate
python -m pip --isolated install --no-index --no-deps "$wheel"
flow --version
```

## Write the workflow

Paste this block to create `orders.csv` and `orders.py`:

```sh
cat > orders.csv <<'CSV'
order_id,status,amount_cents
101,paid,1250
102,pending,900
103,paid,2750
CSV

cat > orders.py <<'PY'
from csv import DictReader

from flow_sdk.local import task


@task(output_codec="json")
def read_orders():
    with open("orders.csv", newline="", encoding="utf-8") as source:
        return list(DictReader(source))


@task(inputs={"orders": "read_orders"})
def paid_total(orders):
    return sum(int(order["amount_cents"]) for order in orders if order["status"] == "paid")
PY
```

`inputs` binds the return value from `read_orders` to the `orders` parameter.
It also establishes execution order. Neither function opens an artifact file
or manually serializes a value: the JSON codec tells RustFlow how to store and
reopen the returned list.

## Stop after the extract, then finish the report

Create an artifact directory and let the runner perform one attempt:

```sh
mkdir -m 700 artifacts
flow run orders.py --db orders.sqlite --artifact-root "$PWD/artifacts" --max-attempts 1
```

This command deliberately exits with status `1`: `read_orders` succeeded,
and `paid_total` is still pending. The runner has exited. Inspect the retained
results:

```sh
flow inspect --db orders.sqlite
```

The report shows `read_orders` as `succeeded` with an object reference and
`paid_total` as `pending`. Move the CSV aside and resume with the same
workflow file, database, and artifact directory:

```sh
mv orders.csv orders.csv.saved
flow resume orders.py --db orders.sqlite --artifact-root "$PWD/artifacts"
```

The resume command exits `0`. `paid_total` is now `succeeded` with
`"value": 4000`. `read_orders` wasn't run again: the file it needs is absent,
and its accepted rows are still available from the artifact directory.

## Inspect without the workflow source

```sh
mv orders.py orders.py.saved
flow inspect --db orders.sqlite
```

You can still see which tasks succeeded and the total. Inspection reads the
database without starting workers, importing the workflow, or decoding the
saved rows. Keep the database and artifact directory together if you want to
resume work; keep the original workflow source for exact resume.

## Where to go next

- [Fetch real data from the World Bank API and write a CSV](world-bank-etl.md).
- [Resume after runner exit](../runbooks/ordinary-resume.md), including the
  distinction between pending work and an uncertain attempt.
- [Pass other Python objects between tasks](../runbooks/local-preview.md#pass-a-python-object-between-tasks).
- [Declare the workflow in YAML](../runbooks/ordinary-yaml.md).
- [Try the local PostgreSQL preview](../runbooks/postgres-preview.md).
