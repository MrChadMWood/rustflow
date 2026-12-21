# Declare asset roles

A task that reads or writes a table often needs some of its column names: the
key to match rows on, the column that orders versions, the columns to group by.
Write those names once, as **roles** of the asset, and give the task a view of
them. The task then asks for a role instead of repeating a column name, and
RustFlow checks the roles before anything runs.

A role is a name you choose, such as `key` or `valid_from`. It maps to one
column name or a list of them. Column names are exact strings, so
`"Customer ID"` is allowed.

Roles are delivered by the execution engine, which runs task DAGs. A
plan with roles that also uses a feature the engine does not run yet, such as
`--artifact-root` or `output_codec`, is refused with `STRUCTURE_ROUTE_SCOPE`.

## Declare roles and bind a parameter

=== "Python"

    ```python title="tasks.py"
    from typing import Annotated
    from flow_sdk.local import AssetView, Uses, asset, task

    dim_customer = asset(
        "dw:dim_customer",
        roles={"key": "customer_id", "valid_from": "valid_from"},
    )

    @task
    def extract():
        return 3

    @task(inputs={"rows": "extract"})
    def load(rows, target: Annotated[AssetView, Uses(match="key")] = dim_customer):
        key = target.column("key")          # "customer_id"
        return rows
    ```

    The parameter default `dim_customer` binds `target` to the asset. You can
    also bind by key: `@task(bind={"target": "dw:dim_customer"})`.

=== "YAML"

    ```yaml title="dag.yaml"
    schema_version: 1
    dag_id: customers
    assets:
      "dw:dim_customer":
        roles:
          key: customer_id
          valid_from: [valid_from]
    producers:
      extract:
        callable: tasks.extract
      load:
        callable: tasks.load
        inputs:
          rows: {task: extract, output: result}
        bind:
          target: "dw:dim_customer"
    ```

    ```python title="tasks.py"
    from typing import Annotated
    from flow_sdk.local import AssetView, Uses

    def extract():
        return 3

    def load(rows, target: Annotated[AssetView, Uses(match="key")]):
        return rows
    ```

    The `Uses(...)` annotation in `tasks.py` counts: the manifest does not
    repeat it. Planning reads `tasks.py` without importing it.

Run it:

```sh
flow run tasks.py --db run.sqlite --run-id nightly
flow run tasks.py --yaml dag.yaml --db run.sqlite --run-id nightly
```

When the task runs, `target` is an `AssetView`: `target.key` is the asset key,
`target.roles` maps each role to its columns, `target.columns("key")` returns
the columns of a role and `target.column("key")` returns the one column of a
single-column role. Asking for a role the asset does not declare raises
`UndeclaredRole`, which names the role and the asset, and fails the attempt.

To test a task without RustFlow, call the function with a view you build:

```python
load(3, asset("dw:dim_customer", roles={"key": "customer_id", "valid_from": "valid_from"}))
```

## Say which roles a task uses

`Uses` is optional. It says which roles the task uses for what: `match`,
`filter`, `order`, `group`, `write` or `requires`. Each takes one role or a
list. When a task states its uses, RustFlow checks that the bound asset
declares every role it names:

```python
target: Annotated[AssetView, Uses(match="key", order="valid_from")]
```

The uses can be written in the annotation or where the parameter is bound,
`bind={"target": {"asset": "dw:dim_customer", "uses": {"match": "key"}}}` in
Python or `target: {asset: "dw:dim_customer", uses: {match: key}}` in YAML. If
both places state uses, they must be equal.

## Keep roles in a separate file

Roles can live in their own file, so a team can share them between DAGs:

```yaml title="assets.yaml"
schema_version: 1
assets:
  "dw:dim_customer":
    roles:
      key: customer_id
      valid_from: [valid_from]
```

```sh
flow run tasks.py --yaml dag.yaml --assets assets.yaml --db run.sqlite --run-id nightly
```

`flow plan`, `flow list`, `flow explain`, `flow run`, `flow resume` and
`flow rerun` accept `--assets`; the Python functions take `assets=PATH`. Pass
the same file again to resume. Each asset is declared in exactly one place:
the Python module, the YAML manifest, one of its fragments or the assets
file.

## See the roles of a run

`flow inspect --run-id RUN` shows, under `assets`, the roles of each bound
asset and the task parameters bound to it, read from the stored plan. The
catalog (`flow catalog export-engine`) shows the same on each asset, once per
plan revision.

## See roles in the catalog

Export the runs into a catalog directory and serve it on your own machine:

```sh
mkdir -m 700 catalog
flow catalog export-engine "$PWD/catalog" --db run.sqlite
python -m http.server --bind 127.0.0.1 --directory catalog 8000
```

Open `http://127.0.0.1:8000/`, choose **Catalog** and open an asset. Its
**About** card lists the asset's roles; the **Roles** tab shows each role with
the columns that fill it and, under **Used by**, the task parameters that use
it and for which clause. **Bound by tasks** lists every task parameter bound to
the asset, the uses it states and whether they come from the Python
annotation or the YAML binding. A plan revision with different roles gets its
own card.

![The Roles tab of an asset: each role with its columns, and the tasks bound to the asset](../screenshots/catalog-asset-roles.png)

## When a role changes

A task's inputs include the roles of the assets it binds. Changing any role of
a bound asset is a change to that task: a [rerun](rerun.md) runs it and its
dependants again. Changing the roles of an asset a task does not bind leaves
that task's results reusable.

Roles declared in the Python module work the same way when the declaration
(`name = asset(...)`, or a `Uses` alias) has its own lines. Only a task whose
code names the declaration, or that binds the asset, runs again. A task that
binds the asset by key and whose code did not change runs its earlier code with
the new roles. If any other module-level code names the declaration, every task
of the module runs again.

## Refusals

| Code | Meaning |
| --- | --- |
| `INVALID_ASSET_STRUCTURE` | An asset key, role name or column is malformed or over a limit. |
| `DUPLICATE_ASSET_STRUCTURE` | One asset is declared in two places; both are named. |
| `UNKNOWN_BOUND_ASSET` | A parameter is bound to an asset that declares no roles. |
| `MISSING_STRUCTURAL_ROLE` | A stated use names a role the bound asset does not declare. |
| `CONFLICTING_USES` | The annotation and the binding state different uses. |
| `INVALID_ASSET_BINDING` | A binding is malformed, or the parameter is also an input or resource. |
| `STRUCTURE_ROUTE_SCOPE` | The plan also uses a feature the execution engine does not run yet. |

Each is reported by `flow plan`, `flow run --check` or `flow run` before
anything is stored, at the line that declares it.

## Limits

An asset declares at most 32 roles; a role has 1 to 16 distinct columns of at
most 256 bytes each, without control characters. A YAML task binds at most 64
parameters, and a YAML manifest or assets file declares at most 64 assets.
