# Capture new data from a source
<!-- generated: status sources -->
<!-- end generated: status sources -->

A *source* is somewhere new data arrives: an inbox, an API, a table that
grows. A *capturing* task polls it, and the deployment keeps the source's
cursor, where the next poll starts, with every poll it accepted. Use a
source so that no row is read twice or skipped, even when runs overlap or
fail.

You need a [project](../automate/projects.md): sources are kept by a
project target.

## Example

The project:

```yaml title="rflow_project.yml"
--8<-- "examples/guides/sources/rflow_project.yml"
```

A flow whose task `capture` reads the orders of `inbox.jsonl` after the
source's cursor and records them as the asset `raw:orders`:

```python title="flows/extract.py"
--8<-- "examples/guides/sources/flows/extract.py"
```

The default `source("orders")` makes `capture` a capturing task: its
parameter receives the source's `cursor` (`None` before the first poll) and
`revision`. The body returns `src.batch(value, cursor=...)` with what it
read, or `src.empty()` when nothing was new.

```python title="flows/load.py"
--8<-- "examples/guides/sources/flows/load.py"
```

`flows/load.py` is the consumer of [Load each new version once](consumers.md).
Write the inbox, create the target and plan the project:

```sh
printf '{"id": 1, "cents": 1250}\n{"id": 2, "cents": 400}\n' > inbox.jsonl
rflow deploy init --target local > /dev/null
rflow project plan --target local --out plan.json | grep -B1 added
```

```text title="Output"
create flow extract
  added source orders (revision 0)
create flow load
  added consumer load.apply.batches of raw:orders (0 pending)
```

The plan lists the source and the consumer each flow adds. Apply it and
capture the first two orders:

```sh
rflow project apply plan.json > /dev/null
rflow run --target local extract --run-id first > /dev/null 2>&1
rflow sources show orders --target local
```

```json title="Output"
{"source": {"name": "orders", "flow": "extract", "task": "capture", "cursor": "2", "revision": 1},
 "schema": {"fields": [{"name": "id", "type": "int64"}, {"name": "cents", "type": "int64"}]},
 "polls": [{"run": "first", "coverage": "batch", "cursor": "2", "range": {"after": 0, "to": 2},
            "landed": 1, "schema_changed": true}]}
```

## Poll again when nothing is new

```sh
rflow run --target local extract --run-id second > /dev/null 2>&1
rflow inspect --target local --run-id second
```

```json title="Output"
{"state": "succeeded", "tasks": {
  "capture": {"state": "succeeded"},
  "announce": {"state": "skipped", "failure": "gate_unsatisfied"}}}
```

An empty poll succeeds and records its range, but adds no version of
`raw:orders`. The gate on `announce` waits for evidence from `capture`:
`materialized` (the poll landed a batch), `covered` (it was empty),
`changed` (its reported schema changed), `succeeded` or `checked`. With
`"otherwise": "skip"` the task is skipped when the evidence is missing.

## Capture what arrives next

```sh
echo '{"id": 3, "cents": 990}' >> inbox.jsonl
rflow run --target local extract --run-id third > /dev/null 2>&1
rflow sources polls orders --target local
```

```json title="Output"
{"source": "orders", "polls": [
  {"run": "third", "coverage": "batch", "cursor": "3", "range": {"after": 2, "to": 3}, "revision": 3},
  {"run": "second", "coverage": "empty", "cursor": "2", "range": {"after": 2}, "revision": 2},
  {"run": "first", "coverage": "batch", "cursor": "2", "range": {"after": 0, "to": 2}, "revision": 1}]}
```

One poll of a source runs at a time: a second run waits for the first poll
to be accepted, then reads the cursor it left. A poll that fails leaves the
cursor where it was, so its retry reads the same rows again.

## What a poll returns

| Argument | Meaning |
| --- | --- |
| `value` (`batch` only) | what the task returns: its output, or its assets |
| `cursor=` | text of at most 3,072 bytes where the next poll starts; unchanged when left out |
| `range=` | a JSON dict, at most 4,096 bytes, naming what this poll read |
| `schema=` | the fields read, `{name: type}`; a change is recorded as `schema_changed` |
| `gap=` | a JSON dict naming what the source lost, such as rows past its retention |

Without a name, `source()` names the source `FLOW.TASK`. In a YAML
manifest, the port is an `inputs` entry: `src: {source: orders}`.

## Reset the cursor

To read everything again, or to skip ahead, reset the cursor. Name the
revision you read with `rflow sources show`, so that a reset never races a
poll you did not see:

```sh
rflow sources reset orders --cursor 0 --expect-revision 2 --target local
```

```text title="Standard error, exit status 2"
rflow: SOURCE_SUPERSEDED: source orders is at revision 3, not 2; nothing was written
```

`--clear` removes the cursor instead. A reset accepted while a poll is
running supersedes that poll: its result writes nothing, and its retry
reads the reset cursor.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `SOURCE_SUPERSEDED`, exit `2` | the source moved past the revision you named | read `rflow sources show` again, and reset from that revision |
| `SOURCE_UNKNOWN`, exit `2` | no applied flow captures from that source | check the name in `rflow sources list` |
| an attempt fails `source_superseded` | the cursor was reset while it ran | nothing: its retry reads the reset cursor |

## Related

- [Load each new version once](consumers.md): the other side of a source.
- [Declare assets and materialize them](assets.md).
- [Triggers](../../reference/project-file.md#triggers): start a capture when
  something changes.
