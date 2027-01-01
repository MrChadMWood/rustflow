# Read partitioned inputs
<!-- generated: status partitions -->
<!-- end generated: status partitions -->

A task reads a partitioned asset through an *input port*: a parameter whose
default is `ASSET.data()`. RustFlow works out which partitions of the input
each of the task's own partitions needs, pins them when the task is
admitted, and passes them to the body. Use a port to roll days up into
months, to compare a day with the one before, or to join two assets.

You need the project of [Partition assets](partitions.md), with the
partitions of December it recorded.

## Example

Add a flow that rolls the daily totals up into one value per month:

```python title="flows/report.py"
--8<-- "examples/guides/partitions/flows/report.py"
```

Apply it and look at what the month of December would read:

```sh
rflow project plan --target local --out plan.json > /dev/null
rflow project apply plan.json > /dev/null
rflow run --target local report --partition monthly=2026-12 --dry-run
```

```json title="Output"
{"dry_run": true, "tasks": {"month": {
  "inputs": [{"asset": "shop:daily_total", "parameter": "days", "domain": "daily", "count": 31,
              "mapping": {"kind": "window", "offset": 0, "span": 1}, "more": true, "slices": "…"}],
  "outputs": [{"asset": "shop:monthly_total", "domain": "monthly", "count": 1,
               "slices": [{"key": "2026-12", "state": "required"}]}]}}}
```

The flow's assets use two domains, so the partition names its domain
(`monthly=`). One month reads the 31 days inside it. Run it:

```sh
rflow run --target local report --partition monthly=2026-12 --run-id report-december > /dev/null 2>&1
rflow inspect-materialization shop:monthly_total --target local
```

```json title="Output"
{"asset": "shop:monthly_total", "materialization": {"partition": "2026-12", "run": "report-december",
  "value": {"total": 2640, "days": 2, "empty": 1, "missing": 28}}}
```

Two days hold a value, 3 December was recorded empty, and 28 days have no
record yet, which `missing="allow"` lets the task run without.

## What the body receives

An unpartitioned input arrives as its value (`None` when it is empty). A
partitioned one arrives as `Slices`: a read-only mapping of partition key
to value, in partition order, each value decoded when first read.

| `Slices` | Meaning |
| --- | --- |
| `slices[key]`, iteration, `len` | the partitions with a value |
| `.empty` | the keys recorded `EMPTY`: absent, not missing |
| `.missing` | the keys with no record (only with `missing="allow"`) |
| `.window(key)` | a time partition's `(start, end)`, or `None` |
| `.within(key)` | the slices inside the window of the task's own partition `key`, as `Slices` |

The slices are pinned when the task is first admitted: a retry or a resumed
run reads the same records, even if newer ones are written meanwhile.

## Choose which partitions a port reads

Which partitions a port reads follows from the task's own partitions. The
same domain reads key by key; a time domain into another reads every window
that intersects (days into a month: 28 to 31 of them; UTC hours into a New
York day: 23, 24 or 25); an unpartitioned side reads the whole asset. A
task with no partitioned output reads the partitions of the run's
selection. Declare only what cannot be inferred:

| Argument | Meaning |
| --- | --- |
| `mapping=window(offset=-1)` | the previous period; `window(span=7)`, the last seven |
| `mapping=latest(3)` | the last three members |
| `mapping="all"` | every member of the input's domain |
| `mapping={"eu": ["de", "fr"], "na": ["us"]}` | a static relation, own key to input keys |
| `mapping=dimensions(date=window(span=2), region="all")` | per dimension of a `multi` input |
| `missing="fail"` (default), `"wait"`, `"allow"` | a partition with no record fails the task before its body runs (`input_missing`), waits for it, or is left out and listed in `.missing` |
| `from_=ASSET` | the output asset whose partitions the mapping starts from, when the task has several |

The arguments are literal values, read without running the module.
`window`, `latest` and `dimensions` come from `rflow.local`.

## Declare a port in YAML

In a YAML manifest, a port is an `inputs` entry that names an asset, on a
plain function whose parameter has no default:

```yaml
producers:
  month:
    callable: tasks.month
    assets: [shop:monthly_total]
    inputs:
      days: {asset: shop:daily_total, missing: allow}
      before: {asset: shop:daily_total, mapping: {window: {offset: -1}}, missing: wait}
```

| YAML `mapping` | Python `mapping=` |
| --- | --- |
| `{window: {offset: -1, span: 7}}` | `window(offset=-1, span=7)` |
| `{latest: 3}` | `latest(3)` |
| `all`, `identity` | `"all"`, `"identity"` |
| `{static: {eu: [de, fr], na: us}}` | `{"eu": ["de", "fr"], "na": "us"}` |
| `{dimensions: {date: {window: {span: 2}}, region: all}}` | `dimensions(date=window(span=2), region="all")` |

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| the task fails with `input_missing` | an input partition has no record, under `missing="fail"` | run the partitions it needs first, or allow or wait for them |
| the task waits | `missing="wait"` and an input partition has no record | run that partition; the task is admitted when it is recorded |
| `PARTITION_MAPPING_INVALID`, `PARTITION_MISSING_INVALID`, exit `2` | a bad `mapping` or `missing` value; the message names the file and line | correct the value |
| `YAML_INVALID_INPUT_PORT`, exit `2` | an entry mixes `asset` with `task` or `output`, or gives `mapping` without `asset` | use one form per entry |

## Related

- [Partition assets](partitions.md) and
  [Find and refresh stale partitions](partition-status.md).
- The SDK reference for [`Slices`](../../reference/sdk/partitions.md#slices),
  [`window`](../../reference/sdk/partitions.md#window),
  [`latest`](../../reference/sdk/sources.md#latest) and
  [`dimensions`](../../reference/sdk/partitions.md#dimensions).
