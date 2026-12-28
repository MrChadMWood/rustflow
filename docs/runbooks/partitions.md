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

A schedule selects partitions per tick with its `partitions` rule (see
"Schedule partitioned flows" in [Run flows on a schedule](schedules.md)), and
a sensor adds and retires dynamic members and requests runs of them (see
"Sensors" in [Run workers on a shared deployment](shared-deployments.md)).

A run without a project (`rflow run flow.py --db run.db --partition us`)
registers its static, dynamic and multi domains and its bindings on its
first run. A time domain needs its pinned timezone data, so an asset in a
time domain runs as a project flow.

In this release a partitioned task's body runs once per run, and its
recorded asset does not name its partitions yet (`"partition": null` in the
run report). Running a body per partition and reading a selected
partition's data are not in the SDK yet.

## Run only some assets

`--asset KEY` (repeatable) runs only the tasks that record those assets,
with the tasks they need through their dependencies; the other tasks of the
flow are skipped (`not_selected`). An asset a task reads is not rerun for
it: the task reads the stored partitions.

```sh
rflow run --target dev orders --partition 2024-03-01 --asset sales:report
```

An asset no task of the flow records is refused with
`SELECT_UNKNOWN_ASSET`.

## Check partition status

`rflow partitions status ASSET` lists the asset's partitions, each with a
status:

| Status | Meaning |
| --- | --- |
| `missing` | No record of the partition |
| `empty` | The partition was accepted as empty (an empty partition is not missing) |
| `current` | It holds a value, and every partition it was computed from is unchanged |
| `stale` | A partition it was computed from has a newer record now (`changed` names it) |
| `in_progress` | An unfinished run will write it (`producers`); `standing` keeps the status underneath |
| `unknown` | Its domain is retired, or the run that wrote it, or the inputs it read, are gone |

```sh
rflow partitions status sales:report --target dev
rflow partitions status sales:report --partitions 2024-03-01..2024-03-07 --target dev
rflow partitions status sales:report --last 7 --only stale --target dev
```

`--partition KEY`, `--partitions FIRST..LAST` or `--last N` (the last N
partitions; for a time domain, the last N closed windows) choose the
partitions; without one the command lists every partition, a page at a
time (`--after KEY` continues from `next_after`). `--only STATUS` keeps one
status (a partition in progress is `in_progress`, not `missing`). The answer also counts each status on the page and shows each
partition's current record. Nothing is inferred from code versions or
times: staleness compares the records a partition read with the records
of those partitions now.

## Rerun a partition

`rflow rerun --partition KEY` (or `--partitions FIRST..LAST`) reruns only
those partitions of the parent run: the selected tasks, and every task of
the parent whose partitions the narrower selection changes, run on them;
tasks the selection does not change are bound to the parent's results.
The other partitions are not touched and keep the parent's records.

```sh
rflow rerun flows/orders.py --parent march --run-id march-fix --from load \
    --downstream --partition 2024-03-02 --target dev
```

A partition outside the parent's selection is refused with
`RERUN_PARTITION_OUTSIDE_PARENT`. After an upstream partition is rerun,
`rflow partitions status` shows the partitions computed from its old
record as `stale` until they are run again.

## Inspect partitions after a run

The static catalog, the OpenLineage export and the history archive read
what the run stored; they never recompute it.

```sh
rflow catalog export-engine catalog/ --db run.db
rflow catalog openlineage-engine --db run.db --run-id RUN
```

- In the catalog, a partitioned asset's **Partitions** tab names its domain
  and the revision read, and shows each key: a static domain lists every
  declared key, a key without a record as missing; an accepted empty
  partition is *completed empty*. The run page shows the partitions
  selected at submission, and an invocation's receipt the input partitions
  its admission pinned, with the record each one read.
- In OpenLineage, the run's DAG event carries `rflow_partitions` (the
  pinned selection), and a partitioned asset is one dataset whose
  `rflow_slices` facet lists the partitions written or pinned (above 64,
  the first, the last and a digest of the full list). Each task's declared
  event lists its partitioned inputs and outputs with their mappings.
- In the history archive, each run states its selection, its pinned input
  partitions and every partition it wrote with its checks, and each batch
  the domain revisions its runs pinned, so a removed run's partitions stay
  readable after the domain changes.

While a body runs once per run (above), its record is whole: the catalog
shows the selection and the domain, with no per-partition record yet.
