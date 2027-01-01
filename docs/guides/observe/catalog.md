# Export the catalog and open the UI
<!-- generated: status catalog -->
<!-- end generated: status catalog -->

The catalog is a directory of static files: the deployment's runs, tasks,
attempts, assets with their partitions and checks, and the lineage between
them, with browser pages to explore them. Export it to let people look at
what ran without access to the database or a running RustFlow service.

## Example

Start from a project applied to a target, with one run:

```python title="flows/orders.py"
--8<-- "examples/guides/catalog/flows/orders.py"
```

```yaml title="rflow_project.yml"
--8<-- "examples/guides/inspect/rflow_project.yml"
```

```sh
rflow run --target prod orders --run-id orders-1 --apply > /dev/null 2>&1
```

## Export it once

`rflow catalog export-engine` writes a catalog of the deployment to a
directory that only you can write:

```sh
mkdir -m 700 catalog
rflow catalog export-engine "$PWD/catalog" --target prod
```

```json title="Output"
{"schema": "rustflow.read/2", "sources": 1, "generation": "…", "unchanged": false,
 "window": {"days": 30, "runs_per_flow": 200}}
```

```sh
ls catalog
```

```text title="Output"
app-layout.js
app.css
app.js
catalog-v1.json
generations
index.html
```

Each export writes a new generation under `generations/` and then switches
`catalog-v1.json` to it, so a reader never sees half of one. An export
whose data did not change reports `"unchanged": true` and switches nothing.

## Open it

Serve the directory with any static web server and open
`http://127.0.0.1:8000/`:

<!-- lane: skip a web server that runs until the reader stops it -->
```sh
python -m http.server --bind 127.0.0.1 --directory catalog 8000
```

![The catalog's list of runs, with their flows and states](../../screenshots/catalog-run-discovery.png)

Choose **Runs** and **Find** to browse, and open a run to see its attempts
and the values it read and wrote:

![A run beside its attempts and the values it read](../../screenshots/catalog-run-detail.png)

The browser pages come from the `rflow-ui` distribution, included in
`rflow[all]`; without it an export writes its data only. See
[Choose what to install](../../learn/choose-what-to-install.md).

## Keep it current

Declare a `catalog` destination, and the deployment's maintenance exports
the catalog there after runs finish:

```yaml title="rflow_project.yml" hl_lines="7-10"
--8<-- "examples/guides/catalog/rflow_project.yml"
```

```sh
rflow run --target prod orders --run-id orders-2 --apply > /dev/null 2>&1
ls site
```

```text title="Output"
app-layout.js
app.css
app.js
catalog-v1.json
generations
index.html
```

A relative `location` is resolved against the project directory. The
`catalog.export` job runs on whichever worker runs maintenance; see
[Run maintenance](../deploy/maintenance.md).

## Choose what it shows

| Option, or setting under `generate.catalog` | Default | Effect |
| --- | --- | --- |
| `--runs-per-flow N`, `window.runs-per-flow` | `200` | the newest N runs of each flow, whatever their age |
| `--days N`, `window.days` | `30` | every run created within N days of the newest |
| `--failure-messages`, `generate.failure-text.export: message` | class only | each failed attempt's failure message |
| `--source`, `generate.source-in-exports` | no source | each task's source text |
| `--keep-generations N`, `retention.catalog.keep-generations` | all; `2` for maintenance | generations kept after a switch |

`--db PATH` may be given up to eight times to export several SQLite
deployments as one catalog.

??? note "Details"

    - The export holds what its window selects. Failure messages and
      task source are left out unless you ask for them.
    - A flow with `catalog.export: false` in its overrides is left out.
    - The same data gives the same generation, so an export after no
      change writes nothing new.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `CATALOG_DESTINATION_FAILED` | others can write the directory | `mkdir -m 700` a new one |
| the page shows no browser view | `rflow-ui` is not installed | install `rflow[all]` and export again |

## Related

- [`rflow catalog`](../../reference/cli/catalog.md)
- [Inspect runs and tasks](inspect.md)
- [Emit OpenLineage events](openlineage.md)
