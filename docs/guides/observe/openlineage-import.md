# Import OpenLineage events
<!-- generated: status lineage -->
<!-- end generated: status lineage -->

A deployment can read the OpenLineage events that other tools write, such
as the scheduler that loads your warehouse, and show their runs, jobs and
datasets beside its own. Import them to see, in one place, what produced
the tables your flows read.

## Example

Another tool writes OpenLineage records, one per line, to files in a
directory. Here it is one nightly job that read `raw.orders` and wrote
`mart.orders`:

```json title="inbox/nightly.ndjson"
--8<-- "examples/guides/openlineage-import/inbox/nightly.ndjson"
```

Name the directory under `lineage.imports` in the project file:

```yaml title="rflow_project.yml" hl_lines="7-10"
--8<-- "examples/guides/openlineage-import/rflow_project.yml"
```

```sh
rflow deploy init --target prod > /dev/null
rflow project plan --target prod --out plan.json 2> /dev/null > /dev/null
rflow project apply plan.json
```

```text title="Output"
applied generation 1 (17 changes)
```

## Read the location

`rflow lineage imports step` reads every applied import once: the new
complete records of each file, which it keeps, and then what they claim:

```sh
rflow lineage imports step --target prod
```

```json title="Output"
{
  "imports": [
    {"import": "warehouse", "status": "read",
     "objects": [{"object": "nightly.ndjson", "status": "advanced", "records": 2,
                  "invalid": 0, "waiting_bytes": 0}]}
  ],
  "projected": 2,
  "native_authority": false
}
```

A worker that runs maintenance does the same as the `lineage.import` job,
so on a shared deployment you need not run the step yourself; see
[Run maintenance](../deploy/maintenance.md).

## See what was imported

```sh
rflow lineage imports show warehouse --target prod
```

```json title="Output"
{
  "import": "warehouse",
  "claims": {
    "runs": [{"run": "0190f4d2-6a2b-7c3d-8e4f-5a6b7c8d9e0f", "state": "COMPLETE",
              "job": {"namespace": "warehouse", "name": "nightly_orders"}}],
    "edges": [{"job": {"namespace": "warehouse", "name": "nightly_orders"},
               "input": {"namespace": "postgres://warehouse:5432", "name": "raw.orders"},
               "output": {"namespace": "postgres://warehouse:5432", "name": "mart.orders"}}],
    "native_authority": false
  },
  "occurrences": [
    {"id": "warehouse/nightly.ndjson@0", "event_type": "START", "state": "projected"},
    {"id": "warehouse/nightly.ndjson@434", "event_type": "COMPLETE", "state": "projected"}
  ]
}
```

`claims` lists the runs with their latest state, the jobs, the datasets
and the edges from input to output, each with the records it comes from.
`occurrences` lists every record in the order it arrived; `--raw` adds
each record's exact bytes, and `--after ORDINAL --limit N` pages through
them. `rflow lineage imports list --target prod` totals every import.

## Where records come from

| `location` | Objects read |
| --- | --- |
| a directory, relative to the project | its regular files whose names do not start with `.` |
| `s3://BUCKET/PREFIX` | the keys under the prefix, with `endpoint`, `region` and `credentials` as for a [destination](../../reference/project-file.md) |

A directory file may still be appended to: its last line waits until its
newline is written. An S3 object is read whole. To read another location,
name a new import.

??? note "Details"

    - An imported event is evidence only. It never starts a run, satisfies
      a condition or changes a run's state, whatever its `eventType`;
      the step report and the claims say so with
      `"native_authority": false`.
    - A record that is not OpenLineage 2-0-2 JSON is kept and counted as
      `invalid`; the records after it are still read.
    - A file that changes before the point already read is reported
      `diverged`, and nothing more of it is read.
    - Records are kept as they arrived, so the claims can be rebuilt even
      when the producer's files are gone.

## What can go wrong

| Message or status | Cause | What to do |
| --- | --- | --- |
| `invalid` is not 0 | a line is not an OpenLineage record | fix the producer; `show --raw` gives the bytes |
| an object is `diverged` | the file was rewritten, not appended to | have the producer write new files |
| `waiting_bytes` is not 0 | the last line has no newline yet | wait for the producer to finish it |
| the step exits `1` | the location cannot be read | check the directory or the S3 settings |

## Related

- [`rflow lineage`](../../reference/cli/lineage.md)
- [Emit OpenLineage events](openlineage.md)
- [Project file: lineage imports](../../reference/project-file.md#lineage-imports)
