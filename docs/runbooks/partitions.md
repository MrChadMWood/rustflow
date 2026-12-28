# Partition assets

A partitioned asset is split by the keys of a *partition domain*: one key
per day, per region, per customer. Declare the domain on the asset, once.
A run names the partitions it covers, and every task that records the
asset works on those partitions.

## Declare an asset's partitions

Pass a domain to `asset(..., partitions=...)`:

```python
from rflow.local import asset, daily, dynamic, multi, static, task

days = asset("sales:daily", partitions=daily(timezone="America/New_York"),
             start="2024-01-01")
regional = asset("sales:regional",
                 partitions=multi(date=daily(), region=static(["us", "eu", "apac"])))
customers = asset("sales:customers", partitions=dynamic("customers"))

@task(assets=["sales:daily"], record_assets=True)
def total():
    return {"sales:daily": 1}
```

The planner reads these calls without running the file, so their
arguments are literal values. A task that produces a partitioned asset
records it (`record_assets=True`); without it, the plan is refused with
`PARTITIONS_NEED_RECORD_ASSETS`. An asset no task records adds nothing to
the plan.

| Domain | Keys | Example key |
| --- | --- | --- |
| `hourly(timezone="UTC", *, offset=None, name=None)` | one per hour, keyed by its UTC start | `2024-03-01T05:00Z` |
| `daily(timezone="UTC", *, offset=None, name=None)` | one per day | `2024-03-01` |
| `weekly(timezone="UTC", *, week_start, offset=None, name=None)` | one per week, starting on `week_start` (`monday` to `sunday`), keyed by its first day | `2024-02-26` |
| `monthly(timezone="UTC", *, day=None, offset=None, name=None)` | one per month, starting on `day` (1 to 31, clamped to the month's last day) | `2024-03` |
| `static(keys, *, name=None)` | the listed keys, in order (at most 4096) | `us` |
| `dynamic(name)` | the keys you add with `rflow partitions add` | `acme` |
| `multi(*, name=None, **dimensions)` | one per combination of 2 to 8 dimensions, joined with `\|` | `2024-03-01\|us` |

`offset` moves a window's start (`"6h"`: a day runs from 06:00 to 06:00).
Keys of `static` and `dynamic` domains use letters, digits and `_ . : -`, at
most 128 characters.

Each domain has a name. Without `name=` it is derived from the definition:
`daily`, `daily.America.New_York`, `weekly.monday.at0600`, `monthly.day15`;
a static domain inside `multi` takes its dimension's name, and a `multi`
domain joins its dimension names (`date.region`). Two assets that use the
same domain map to each other key by key. One name with two definitions is
refused with `PARTITION_DOMAIN_CONFLICT`, naming both assets; pass `name=`
to tell them apart.

The asset's *extent* limits which keys of the domain it has: `start` and
`end` (time keys, inclusive), `exclude` (keys), and `include_open=True` to
count the window that has not ended yet. Another asset in the same domain
keeps its own extent.

In a YAML DAG, the same declaration goes in the `assets:` section:

```yaml
assets:
  sales:daily:
    partitions: {daily: {timezone: America/New_York}}
    start: "2024-01-01"
  sales:regional:
    partitions: {multi: {date: daily, region: {static: [us, eu, apac]}}}
producers:
  load:
    callable: tasks.load
    record_assets: [sales:daily, sales:regional]
```

A domain is `hourly`, `daily` or `monthly`, or one of `{hourly: {...}}`,
`{daily: {...}}`, `{weekly: {week-start: monday}}`, `{monthly: {day: 15}}`,
`{static: [KEY, ...]}`, `{dynamic: NAME}` and `{multi: {DIMENSION: DOMAIN}}`,
with an optional `name`. The time options are `timezone`, `offset`,
`week-start` and `day`; the extent keys are `start`, `end`, `exclude` and
`include-open`.

## Register domains and bindings with the project

In a [project](projects.md), `rflow project plan` registers what the flows
declare: each domain their recorded assets use (a time domain with the
timezone data it is pinned to, as a schedule is) and each asset's binding
to its domain:

```text
create partition_domain daily.America.New_York
create asset_partition sales:daily (domain daily.America.New_York)
```

A domain also declared in the project file's `partitions:` section must
have the same definition. An asset keeps its domain for life: a flow that
binds it to another domain, or two flows that bind it differently, are
refused with `ASSET_PARTITION_CONFLICT`. A changed extent shows as
`update asset_partition`. A run of a project flow needs its domains and
bindings applied.

## Run partitions

Name the partitions with `--partition KEY` (repeatable) or
`--partitions FIRST..LAST` (inclusive) or `--partitions all`. When the
flow's assets use more than one domain, prefix the domain:
`--partition region=eu`.

```sh
rflow run --target dev orders --partition 2024-03-01
rflow run --target dev orders --partitions 2024-03-01..2024-03-07
rflow deploy submit --flow orders --run-id march-1 --partition 2024-03-01 --target dev
```

The selection is part of the run: running the same partitions again
continues their unfinished run, and other partitions start a run of their
own. A key outside the domain is refused with `PARTITION_KEY_INVALID`, and a
task output that no selected domain reaches with
`PARTITION_SELECTION_REQUIRED`.

`--dry-run` prints each partitioned task's partitions (its *slices*) and
writes nothing:

```sh
rflow run --target dev orders --partitions 2024-03-01..2024-03-02 --dry-run
```

```json
{"dry_run":true,"tasks":{"total":{"inputs":[],"outputs":[{"asset":"sales:daily","count":2,
 "domain":"daily.America.New_York","slices":[{"key":"2024-03-01","state":"required"},
 {"key":"2024-03-02","state":"required"}],"states":{"required":2}, ...}]}},"version":1}
```

`rflow explain --run-id RUN --task TASK` shows the same `partitions` for a
submitted run.

A run without a project (`rflow run flow.py --db run.db --partition us`)
registers its static, dynamic and multi domains and its bindings on its
first run. A time domain needs its pinned timezone data, so an asset in a
time domain runs as a project flow.

## Write a partitioned task

A task's body runs for the partitions its run selected (the plan's
*slices*), in one attempt. `partition_keys(asset)` names them, in partition
order, and `partition_window(asset, key)` gives a time partition's
`(start, end)` as UTC datetimes (`None` for a static or dynamic domain). A
body that calls neither declares nothing more.

Return one value per partition: a dict of partition key to value. A task
with one selected partition may return the bare value. Return `EMPTY` as a
partition's value, or as the whole asset's, when it has no data: the
slice is recorded as intentionally empty (`"coverage": "empty"`), which
is accepted evidence, not a missing slice. A return that leaves out a
selected partition, or adds one the run did not select, fails the task
(`output_codec`) and records nothing.

```python
from rflow.local import AssetResult, EMPTY, asset, daily, hourly, partition_keys, task

hours = asset("sales:hourly", partitions=hourly(), start="2024-01-01T00:00Z")
days = asset("sales:daily", partitions=daily("America/New_York"), start="2024-01-01")
rates = asset("fx:rates")

@task(assets=["sales:daily", "sales:summary"], record_assets=True,
      checks={"positive": "sales:daily"})
def total(hourly=hours.data(), rates=rates.data()):
    by_day = {}
    for day in partition_keys(days):
        inside = hourly.within(day)
        by_day[day] = sum(inside.values()) * rates["usd"] if inside else EMPTY
    values = [value for value in by_day.values() if value is not EMPTY]
    return AssetResult({"sales:daily": by_day, "sales:summary": sum(values)},
                       checks={"positive": True})
```

A check over a partitioned asset is reported per partition: `True`,
`False` or `"error"` for every partition with a value, or a dict of
partition key to verdict. A partition returned `EMPTY` has no value to
check.

## Read an asset's data

`ASSET.data()` as a parameter's default makes an *input port*: the
parameter receives the asset's current data when the task runs. An
unpartitioned asset arrives as its value (`None` when it is empty). A
partitioned one arrives as `Slices`: a read-only mapping of partition key
to value, in partition order, each value decoded when first read.

| `Slices` | Meaning |
| --- | --- |
| `slices[key]`, iteration, `len` | the slices with a value |
| `.empty` | the keys recorded `EMPTY`: absent, not missing |
| `.missing` | the keys with no record (only under `missing="allow"`) |
| `.window(key)` | a time slice's `(start, end)`, or `None` |
| `.within(key)` | the slices inside the window of the task's own partition `key`, as `Slices` |

Which slices a port reads follows from the task's own partitions, and is
inferred: the same domain reads key by key, a time domain into another
time domain reads every window that intersects (hours into a New York day:
23, 24 or 25 of them), and an unpartitioned side reads or produces the
whole asset. A task with no partitioned output reads the slices of the
run's selection. Declare only what inference cannot know:

| Argument | Meaning |
| --- | --- |
| `mapping=window(offset=-1)` | the previous period; `window(span=7)`, the last seven |
| `mapping=latest(3)` | the last three members |
| `mapping="all"` | every member of the input's domain |
| `mapping={"eu": ["de", "fr"], "na": ["us"]}` | a static relation, downstream key to input keys |
| `mapping=dimensions(date=window(span=2), region=("area", {...}))` | per input dimension of a `multi` asset: a mapping from the dimension of the same name, `(DIMENSION, mapping)`, or `"all"` |
| `missing="fail"` (default), `"wait"`, `"allow"` | a slice with no record fails the task before its body runs, waits for it, or runs without it (listed in `.missing`) |
| `from_=ASSET` | the one output asset whose partitions the mapping starts from |

The arguments are literal values. The slices are pinned at the task's
first admission: a retry or a resumed run reads the same records. A
`missing="fail"` slice fails the task with `input_missing`.

`rflow run --dry-run` lists each port's slices, and the run report lists
each recorded partition under its asset's `partitions`, with its coverage
and checks:

```json
"materializations": {"sales:daily": {"checks": {}, "partitions": {
  "2024-11-03": {"coverage": "value", "partition": "2024-11-03", "slot": "asset_00@2024-11-03",
                 "size": 3, "digest": "sha256:...", "accepted_at_ms": 1730600000000,
                 "checks": {"positive": {"severity": "error", "verdict": "pass"}}},
  "2024-11-05": {"coverage": "empty", "partition": "2024-11-05", "accepted_at_ms": 1730600000000,
                 "checks": {}}}}}
```

From Python, `rflow.local.run(source, db=..., partitions=...)` takes a key,
a `FIRST..LAST` range, `"all"`, or a list of them, as `--partition` and
`--partitions` do.

A YAML DAG does not declare input ports yet: read a partitioned asset from
a Python task.
