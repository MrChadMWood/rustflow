# Declare asset roles
<!-- generated: status asset-roles -->
<!-- end generated: status asset-roles -->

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
    from rflow.local import AssetView, Uses, asset, task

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
    from rflow.local import AssetView, Uses

    def extract():
        return 3

    def load(rows, target: Annotated[AssetView, Uses(match="key")]):
        return rows
    ```

    The `Uses(...)` annotation in `tasks.py` counts: the manifest does not
    repeat it. Planning reads `tasks.py` without importing it.

Run it:

```sh
rflow run tasks.py --db run.sqlite --run-id nightly
rflow run tasks.py --yaml dag.yaml --db run.sqlite --run-id nightly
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
rflow run tasks.py --yaml dag.yaml --assets assets.yaml --db run.sqlite --run-id nightly
```

`rflow plan`, `rflow list`, `rflow explain`, `rflow run`, `rflow resume` and
`rflow rerun` accept `--assets`; the Python functions take `assets=PATH`. Pass
the same file again to resume. Each asset is declared in exactly one place:
the Python module, the YAML manifest, one of its fragments or the assets
file.

## Describe an asset

An asset can also say what it holds, who owns it and how it is tagged. All
three are optional; write only the ones you want. They are not given to the
task: the view a task receives has the roles alone.

=== "Python"

    ```python
    orders = asset(
        "dw:orders",
        roles={"key": "order_id"},
        description="One row per order.",
        owners=["team:sales", {"name": "user:jdoe", "type": "MAINTAINER"}],
        tags=["pii", {"tier": "gold"}],
    )
    ```

=== "YAML"

    ```yaml
    assets:
      "dw:orders":
        roles: {key: order_id}
        description: One row per order.
        owners: [team:sales, {name: user:jdoe, type: MAINTAINER}]
        tags: [pii, {tier: gold}]
    ```

- `description` is text of 1 to 4,096 bytes; newlines and tabs are allowed.
- `owners` is a list of 1 to 16 owners. Each is a name (`team:sales`,
  `user:jdoe`) or a `{name, type}` pair whose `type` says what kind of owner
  it is (`MAINTAINER`), as in OpenLineage's ownership facet. A name appears
  once.
- `tags` is a list of 1 to 32 tags. Each is a key (`pii`) or a one-entry
  `{key: value}` pair (`{tier: gold}`). A key appears once.

`roles` is optional too, so an asset can carry only a description. The same
fields are accepted in a YAML fragment and in an assets file, and Python and
YAML that say the same thing make the same plan. Only an asset some task binds
enters the plan.

The plan records the fields as written. A field you leave out is absent from
the plan, the catalog and lineage; it is never filled with an empty value or
guessed. The catalog shows them on the asset page, marked **declared**,
and `rflow catalog openlineage-engine` exports them as OpenLineage
`documentation`, `ownership` and `tags` dataset facets.

A field of the wrong shape is refused with `INVALID_ASSET_METADATA` before
anything is stored; the message names the asset and the key:

```text
line 3: INVALID_ASSET_METADATA: asset dw:orders: owners entry 1 must be a name of 1 to 256 bytes or {"name": ..., "type": ...} with a type of 1 to 64 bytes, without control characters
```

These fields describe the asset; they are not a data contract, and RustFlow
does not generate one from them.

## Name the physical dataset

Lineage names an asset by its key, in the deployment's own namespace
(`rflow://` and 32 hexadecimal digits). When the asset is a bucket and key,
a table or a path that other tools also read or write, say which one, so
their lineage and RustFlow's name the same dataset. The name is the
OpenLineage identity of the data: a namespace for the storage and a name
within it. Nothing else changes: RustFlow does not read or write the
dataset, and your task code still does the I/O.

=== "Python"

    ```python
    orders = asset(
        "lake:orders",
        dataset={"namespace": "s3://sales-lake", "name": "raw/orders.json"},
    )


    @task(assets=["lake:orders"], record_assets=True)
    def extract_orders():
        rows = fetch_orders()
        put_object("sales-lake", "raw/orders.json", rows)
        return len(rows)
    ```

=== "YAML"

    ```yaml
    assets:
      "lake:orders":
        dataset: {namespace: "s3://sales-lake", name: raw/orders.json}
    ```

- `dataset` is optional. When given it has exactly two texts: `namespace`
  of 1 to 256 bytes and `name` of 1 to 1,024 bytes (an S3 key's bound),
  without control characters. Use the form of
  [OpenLineage's naming conventions](https://openlineage.io/docs/spec/naming/)
  for the storage, such as `s3://BUCKET` with the object key, or
  `postgres://HOST:PORT` with `DATABASE.SCHEMA.TABLE`.
- The namespaces `rflow://` and `rflow-value://` are RustFlow's own and are
  refused.
- Two assets of one plan cannot name the same dataset; the refusal names
  both (`INVALID_ASSET_METADATA: assets lake:a and lake:b both name the
  dataset ...`).

The declaration counts for an asset some task binds or produces
(`assets=[...]`). The plan records it, so `rflow plan` shows it under the
asset and declaring or changing it is a new plan revision; like a
description, it is not a task input and reruns nothing. `rflow inspect` lists
it with the asset's roles.

`rflow catalog openlineage-engine` and `rflow lineage emit` then name the
asset by the declared namespace and name wherever it appears: as the
producing attempt's `COMPLETE` output, as an input of the tasks that read
it, in the declared task and DAG jobs, and in its one `DatasetEvent` per plan
revision. Each of those datasets also carries the standard `symlinks` facet
with one identifier, the asset key in the `rflow://` namespace with type
`RFLOW_ASSET`, so a lineage consumer can still find the RustFlow asset. An
asset without a `dataset` keeps its key as its name. The runs of an older
revision keep the name that revision declared.

A `dataset` is one fixed name per asset. A partitioned asset whose slices are
separate objects still names one dataset (a prefix, for example); each
slice's partition is in the `rflow_slices` facet.

## Reuse one function for several assets

One function can do the same work for several assets: count the keys of
customers and of products, or load two dimensions the same way. Write the
function once and bind it once per asset. Each binding is a task of its own.

=== "Python"

    ```python title="reuse.py"
    --8<-- "examples/guides/asset-roles/reuse.py"
    ```

    `count_keys.bind(source=customers)` is a task named `customer_keys`,
    after the name it is assigned to. It runs `count_keys` with `source`
    bound to `customers`. A keyword argument of `bind` names a parameter of
    the function. Its value is an `asset(...)` declaration of the module, or
    the output of a task defined above, such as `extract.output`. A function
    you bind is not a task itself: only its bindings run. They take the
    options of its `@task(...)`, such as `retry`. To give one binding other
    options, apply `task(...)` to a plain function instead:
    `product_keys = task(retry={"delay_ms": 5000}, bind={"source": "erp:products"})(count_keys)`.

    A type checker such as mypy checks the arguments of `bind` against the
    function. It reports a misspelled parameter, or a value of the wrong
    type, such as a string where the function takes an `AssetView`.

=== "YAML"

    ```yaml title="reuse.yaml"
    --8<-- "examples/guides/asset-roles/reuse.yaml"
    ```

    ```python title="tasks.py"
    --8<-- "examples/guides/asset-roles/tasks.py"
    ```

    Two producers name the same callable, `tasks.count_keys`. Each producer
    is a task with its own bindings and options.

Run either one, in a fresh directory:

```sh
rflow run reuse.py --db reuse.sqlite --run-id reuse
rflow run tasks.py --yaml reuse.yaml --db reuse.sqlite --run-id reuse
```

`customer_keys` returns 1 and `product_keys` returns 2. Each task has its own
attempts, retries, results and holds: a retry of `product_keys` does not run
`customer_keys` again. `rflow inspect --db reuse.sqlite --run-id reuse` lists
each asset with the one task bound to it.

A [rerun](../run/rerun.md) treats the tasks of one function like this:

- An edit of the function changes every task it backs.
- An edit of one task's binding, or of the roles of an asset only that task
  binds, changes that task alone. Its dependants change with it.

Preview it after changing the roles of `erp:products` in `reuse.py` or in
`reuse.yaml`:

```sh
rflow rerun reuse.py --parent reuse --from report --db reuse.sqlite --dry-run
rflow rerun tasks.py --yaml reuse.yaml --parent reuse --from report --db reuse.sqlite --dry-run
```

`customer_keys` keeps its result (`bind`); `product_keys` and `report` run
again. In YAML, an edit to one producer's entry changes that task alone, and
an edit of `count_keys` in `tasks.py` changes both producers. See
[what a rerun runs again](../run/rerun.md#change-the-code).

## See the roles of a run

`rflow inspect --run-id RUN` shows, under `assets`, the roles of each bound
asset and the task parameters bound to it, read from the stored plan. The
catalog (`rflow catalog export-engine`) shows the same on each asset, once per
plan revision.

## See roles in the catalog

Export the runs into a catalog directory and serve it on your own machine:

```sh
mkdir -m 700 catalog
rflow catalog export-engine "$PWD/catalog" --db run.sqlite
python -m http.server --bind 127.0.0.1 --directory catalog 8000
```

Open `http://127.0.0.1:8000/`, choose **Catalog** and open an asset. Its
**About** card lists the asset's roles; the **Roles** tab shows each role with
the columns that fill it and, under **Used by**, the task parameters that use
it and for which clause. **Bound by tasks** lists every task parameter bound to
the asset, the uses it states and whether they come from the Python
annotation or the YAML binding. A plan revision with different roles gets its
own card.

![The Roles tab of an asset: each role with its columns, and the tasks bound to the asset](../../screenshots/catalog-asset-roles.png)

## When a role changes

A task's inputs include the roles of the assets it binds. Changing any role of
a bound asset is a change to that task: a [rerun](../run/rerun.md) runs it and its
dependants again. Changing the roles of an asset a task does not bind leaves
that task's results reusable. This holds wherever the roles are declared: in
the YAML manifest, one of its fragments, an assets file or the Python module.

Roles declared in the Python module work the same way when the declaration
(`name = asset(...)`, or a `Uses` alias) has its own lines. Only a task whose
code names the declaration, or that binds the asset, runs again. A task that
binds the asset by key and whose code did not change runs its earlier code with
the new roles. If any other module-level code names the declaration, every task
of the module runs again.

A description, owners, tags or a dataset are not task inputs. Changing them in the YAML
manifest, a fragment or an assets file runs nothing again. In the Python module
they are part of the declaration's lines, so the rule above applies to them as
to roles.

## Refusals

| Code | Meaning |
| --- | --- |
| `INVALID_ASSET_STRUCTURE` | An asset key, role name or column is malformed or over a limit. |
| `INVALID_ASSET_METADATA` | An asset's `description`, `owners`, `tags` or `dataset` has the wrong shape or is over a limit, or two assets name one dataset; the asset and key are named. |
| `DUPLICATE_ASSET_STRUCTURE` | One asset is declared in two places; both are named. |
| `UNKNOWN_BOUND_ASSET` | A parameter is bound to an asset that declares no roles. |
| `MISSING_STRUCTURAL_ROLE` | A stated use names a role the bound asset does not declare. |
| `CONFLICTING_USES` | The annotation and the binding state different uses. |
| `INVALID_ASSET_BINDING` | A binding is malformed or names no parameter of the function, or the parameter is also an input or resource. |
| `STRUCTURE_ROUTE_SCOPE` | The plan also uses a feature the execution engine does not run yet. |

Each is reported by `rflow plan`, `rflow run --check` or `rflow run` before
anything is stored, at the line that declares it.

## Limits

An asset declares at most 32 roles; a role has 1 to 16 distinct columns of at
most 256 bytes each, without control characters. A description has at most
4,096 bytes; an asset has at most 16 owners and 32 tags, each name, key or
value of at most 256 bytes and each owner type of at most 64 bytes, without
control characters. A dataset namespace has at most 256 bytes and its name at
most 1,024. A YAML task binds at most 64
parameters, and a YAML manifest or assets file declares at most 64 assets.
