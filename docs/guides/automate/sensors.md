# Start runs from a sensor

A *sensor* is a function you write that looks for new work, such as files
in a directory or rows in a table, and requests one run for each piece it
finds. Use one when neither the clock nor another flow says when to run,
but an outside system does.

## Example

The sensor `new_files` requests a run of the flow `load` for each new file
in `inbox/`. Its *cursor*, the last file name it saw, is stored with the
runs it requests:

```python title="flows/inbox.py"
--8<-- "examples/guides/sensors/flows/inbox.py"
```

```python title="flows/load.py"
--8<-- "examples/guides/sensors/flows/load.py"
```

```yaml title="rflow_project.yml"
--8<-- "examples/guides/sensors/rflow_project.yml"
```

A sensor needs no project-file entry: each `@sensor` function is applied
with the project like a flow, and named by its file and function:

```sh
mkdir inbox
echo "1250 830" > inbox/orders-001.csv
echo "4100" > inbox/orders-002.csv
rflow project flows
```

```text title="Output"
inbox.new_files	sensor	flows/inbox.py	1 tasks
load	python	flows/load.py	1 tasks
```

Apply the project and run the target's one command. A new sensor is due at
once; its evaluation requests two runs, and the same command runs them:

```sh
rflow run --target local --apply 2> /dev/null | tail -n 1
```

```json title="Output"
{"event": "exited", "exit": "idle", "automation": {"requested": 1},
 "runs": {"succeeded": 3, "failed": 0}}
```

The three runs are the evaluation itself and one run of `load` per file.
Each requested run is `SENSOR:KEY` and reads its params with
`run_context().params`:

```sh
rflow runs list --target local --flow load
```

```json title="Output"
{"runs": [
  {"run": "inbox.new_files:orders-001.csv", "state": "succeeded",
   "context": {"kind": "sensor", "params": {"file": "orders-001.csv"}}},
  {"run": "inbox.new_files:orders-002.csv", "state": "succeeded",
   "context": {"kind": "sensor", "params": {"file": "orders-002.csv"}}}
]}
```

Workers holding the `automation` role evaluate the sensor at most every
`every` (at least `1m`). The transaction that accepts the body's result
records its requests and the new cursor together, so a worker killed in the
body applies nothing, and the body runs again later. Sensor bodies are
always repeated after a lost worker: make them only read.

## Try a sensor without writing anything

`--dry-run` runs the body once in the command's own process and prints what
it would request:

```sh
echo "990" > inbox/orders-003.csv
rflow sensors evaluate inbox.new_files --dry-run --target local
```

```json title="Output"
{"dry_run": true, "sensor": "inbox.new_files", "cursor_before": "orders-002.csv",
 "evaluation": {"cursor": "orders-003.csv", "more": false,
                "requests": [{"flow": "load", "key": "orders-003.csv",
                              "params": {"file": "orders-003.csv"}}]}}
```

## Evaluate now

Without `--dry-run`, the command starts one evaluation now instead of
waiting for `every`, recorded as manual with your name. Workers then run it
like any other evaluation:

```sh
rflow sensors evaluate inbox.new_files --target local --actor alice > /dev/null 2>&1
rflow run --target local > /dev/null
rflow sensors show --target local inbox.new_files
```

```json title="Output"
{"sensor": {"name": "inbox.new_files", "state": "active", "cursor": "\"orders-003.csv\""},
 "evaluations": [
   {"evaluation": 1, "result": "requested",
    "explanation": {"requested": ["orders-001.csv", "orders-002.csv"]}},
   {"evaluation": 2, "result": "requested",
    "explanation": {"manual": {"actor": "alice"}, "requested": ["orders-003.csv"]}}
 ]}
```

`show` also lists every request by key with its run and outcome;
`--evaluation N` adds which keys that evaluation requested, replayed or
refused.

## Reset the cursor

`rflow sensors reset NAME --clear` (or `--cursor JSON`) starts the sensor
over. A key it returns again is a run it already requested, so nothing runs
twice:

```sh
rflow sensors reset --target local inbox.new_files --clear > /dev/null
rflow run --target local | tail -n 1
```

```json title="Output"
{"event": "exited", "automation": {"requested": 1}, "runs": {"succeeded": 1}}
```

The one run is the evaluation; it found three files and replayed all three.
`rflow sensors pause` and `resume` stop and restart evaluation, and
`sensors.settings.NAME.every` in the project file overrides the interval.

## What can go wrong

| Message or state | Cause | Do |
| --- | --- | --- |
| `request_conflict` | a key returned again with other params | The whole evaluation is refused and the cursor stays; keep a key's params stable. |
| `SENSOR_REFUSED` | `evaluate` while the sensor is paused, retired, or an evaluation is in flight | Resume it, or run the workers first. |
| `FLOW_IS_EVALUATOR` | `rflow run --target T inbox.new_files` | Only the sensor runs its body; use `rflow sensors evaluate`. |
| `PROJECT_NOT_APPLIED` | the project changed since the last apply | Plan and apply. |

Every evaluation is a run, so a sensor every minute adds 1,440 runs a day.
Keep their history short with a `retention.runs.keep-last` rule.

## Related

- [Project file: Sensors](../../reference/project-file.md#sensors) lists
  the settings and rules.
- [Start a flow when something happens](triggers.md) starts runs from
  recorded evidence without code.
- [Partition assets](../data/partitions.md) covers sensors that add keys to
  a dynamic domain.
