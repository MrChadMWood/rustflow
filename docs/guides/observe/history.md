# Export run history
<!-- generated: status history -->
<!-- end generated: status history -->

RustFlow can write each finished run, and the outcome of each of its tasks,
to an archive of Parquet and JSON files in a directory or an S3 bucket. Use
it to keep a complete record while [retention](../deploy/retention.md)
removes old runs from the deployment, or to query your runs with any tool
that reads Parquet.

## Example

Declare a `history` destination, here next to a rule that keeps only the
newest run:

```python title="flows/orders.py"
--8<-- "examples/guides/catalog/flows/orders.py"
```

```yaml title="rflow_project.yml" hl_lines="7-13"
--8<-- "examples/guides/history/rflow_project.yml"
```

Run the flow twice. After each run the deployment's maintenance writes
the new history to the destination:

```sh
rflow run --target prod orders --run-id orders-1 --apply > /dev/null 2>&1
rflow run --target prod orders --run-id orders-2 > /dev/null 2>&1
ls history | sed 's/-[0-9a-f]*\./-DIGEST./' | sort
```

```text title="Output"
batch-DIGEST.json
batch-DIGEST.json
outcomes-DIGEST.parquet
outcomes-DIGEST.parquet
runs-DIGEST.json
runs-DIGEST.json
```

Each batch has the task outcomes as a Parquet file, the runs it finished
as a JSON file, and a manifest, `batch-DIGEST.json`, written last with the
digests of both.

## Read a removed run from the archive

Maintenance removes `orders-1`, which the rule no longer keeps, only
because the archive has it:

```sh
rflow maintenance run --target prod > /dev/null
rflow deploy inspect --run-id orders-1 --target prod
```

```json title="Output"
{
  "run": "orders-1",
  "state": "removed",
  "tombstone": {"rule": "keep_last", "outcome": "succeeded", "archive_batch": "sha256:…"},
  "archive": {
    "destination": "history",
    "file": "runs-….json",
    "run": {"flow": "orders", "outcome": "succeeded",
            "invocations": [{"task": "extract", "state": "succeeded", "epoch": 1, "retries_used": 0},
                            {"task": "load", "state": "succeeded", "epoch": 1, "retries_used": 0}]}
  }
}
```

The tombstone names the archive batch, and `archive.run` is the run as it
was archived, with every task's outcome.

## Read the archive

`rflow history read-engine` reads every acknowledged batch of an archive
and checks it against the deployment:

```sh
rflow history read-engine "$PWD/history" --target prod
```

```json title="Output"
{
  "batches": [
    {"events": [{"run": "orders-…", "task": "…", "succeeded": true, "epoch": 1,
                 "event": "…", "outcome_digest": "…"},
                "…"],
     "read_from": {"kind": "batch", "parquet": {"path": "outcomes-….parquet", "sha256": "…", "size": "…"}}},
    "…"
  ],
  "generation": 0,
  "next": null
}
```

Each event is one task's accepted outcome. `--after NEXT --limit N` pages
through the batches.

## Export by hand

Without a destination, export to a directory of your choice; it is created
when absent. Here the destination already has every outcome:

```sh
rflow history export-engine "$PWD/copy" --target prod
```

```json title="Output"
{"archived": {"batches": 2, "runs": 1}, "batches": [], "pending": 0}
```

Each outcome is exported once for the deployment, to whichever archive
took it, so this export writes no batch. Use one archive per deployment. `rflow history compact-engine DIR --target T` packs two to
four batches into one at a time, as a new generation, and deletes nothing.

??? note "Details"

    - A `location` is a directory, relative to the project directory, or
      `s3://BUCKET[/PREFIX]` with `endpoint`, `region` and `credentials` as
      in the [project file](../../reference/project-file.md). A project
      declares at most one `history` destination.
    - `generate.history.export: false` stops the `history.export` job and
      keeps the destination. While a `retention.runs` rule is set and
      export is off, the plan warns `HISTORY_NOT_ARCHIVED`: removed runs
      would keep only their tombstones.
    - Files and S3 objects are written once and never replaced.
    - `read-engine --generation G` reads as of one generation of packs;
      `0` is before any pack.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `HISTORY_NOT_ARCHIVED` warning | a retention rule is set without history export | declare a `history` destination |
| a run is not removed | its history is not archived yet | let maintenance run `history.export` first |

## Related

- [`rflow history`](../../reference/cli/history.md)
- [Keep and remove old runs and values](../deploy/retention.md)
- [Run maintenance](../deploy/maintenance.md)
