# Emit OpenLineage events
<!-- generated: status lineage -->
<!-- end generated: status lineage -->

RustFlow writes what its runs did as [OpenLineage](https://openlineage.io/)
events: a start and an end for each run and task, with the datasets each
read and wrote. Emit them to hand your lineage to a tool that reads
OpenLineage, such as Marquez or a data catalog.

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

## Emit once

`rflow lineage emit` writes every event not yet written as one segment
file and its manifest:

```sh
rflow lineage emit --to "$PWD/lineage" --target prod > emit.json
python -c 'import json; print(json.load(open("emit.json"))["acknowledged"])'
ls lineage
```

```text title="Output"
{'batches': 1, 'events': 9}
manifests
segments
```

The destination directory is created private to you; its parent must
exist. Each segment is newline-delimited JSON, one event a line:

```sh
python - <<'PY'
import json, pathlib
for path in sorted(pathlib.Path("lineage/segments").iterdir()):
    for line in path.read_text().splitlines():
        event = json.loads(line)
        print(event.get("eventType", "declared"), event["job"]["name"])
PY
```

```text title="Output"
declared orders
declared orders.extract
declared orders.load
START orders
START orders.extract
COMPLETE orders.extract
START orders.load
COMPLETE orders.load
COMPLETE orders
```

The first events declare each job and its datasets; the rest follow the
run. Running the command again writes only what is new, and nothing when
nothing is, whichever directory you name.

## Emit after every run

Declare a `lineage` destination, and the deployment's maintenance emits
after runs finish:

```yaml title="rflow_project.yml" hl_lines="7-10"
--8<-- "examples/guides/openlineage/rflow_project.yml"
```

```sh
rflow run --target prod orders --run-id orders-2 --apply > /dev/null 2>&1
ls events
```

```text title="Output"
manifests
segments
```

A `location` is a directory, resolved against the project directory when
relative, or `s3://BUCKET[/PREFIX]` with `endpoint`, `region` and
`credentials` as in the [project file](../../reference/project-file.md).
The `lineage.emit` job runs on whichever worker runs maintenance; see
[Run maintenance](../deploy/maintenance.md).

## Choose what is emitted

| Option, or setting | Default | Effect |
| --- | --- | --- |
| `--events run,job,dataset` | all | the event families written |
| `--failure-messages`, `generate.failure-text.export: message` | class only | each failed attempt's failure message |
| `--source`, `generate.source-in-exports` | no source | each task's source text as a job facet |
| `--include-evaluations` | left out | sensor and recovery evaluator runs too |
| `generate.lineage.emit: false` | on with a destination | stop emitting, keeping the destination |

??? note "Details"

    - Delivery is at least once. A manifest names its segment, the number
      of events and their digest; a reader takes a segment only once its
      manifest exists, and drops duplicates by the keys the manifest's
      `dedupe` lists.
    - Files and S3 objects are written once and never replaced.
    - The namespace, `rflow://DEPLOYMENT`, is the deployment's own.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `LINEAGE_DESTINATION_FAILED` | the parent of `--to` does not exist | create the parent first |
| nothing is written to a new directory | each event is written once for the deployment, to whichever destination took it | read the older segments where they were written |

## Related

- [`rflow lineage`](../../reference/cli/lineage.md)
- [Import OpenLineage events](openlineage-import.md)
- [Export the catalog and open the UI](catalog.md)
