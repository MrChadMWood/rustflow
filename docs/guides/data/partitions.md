# Partition assets
<!-- generated: status partitions -->
<!-- end generated: status partitions -->

A *partitioned* asset is split by the keys of a *partition domain*: one key
per day, per region or per customer. A run names the partitions it covers,
and the task that produces the asset computes one value per partition.
Partition an asset when you load, fix or backfill it a piece at a time.

You need a [project](../automate/projects.md): a run of partitions runs on
a project target.

## Example

A project with one dynamic domain, `customers`, whose keys you add later:

```yaml title="rflow_project.yml"
--8<-- "examples/guides/partitions/rflow_project.yml"
```

A flow that produces one total per day:

```python title="flows/orders.py"
--8<-- "examples/guides/partitions/flows/orders.py"
```

And one that produces one total per customer:

```python title="flows/customers.py"
--8<-- "examples/guides/partitions/flows/customers.py"
```

Create the target and apply the project. The plan registers each domain
the flows use and each asset's binding to its domain:

```sh
rflow deploy init --target local > /dev/null
rflow project plan --target local --out plan.json | grep partition
rflow project apply plan.json > /dev/null
```

```text title="Output"
create partition_domain customers
create partition_domain daily
create asset_partition shop:customer_total (domain customers)
create asset_partition shop:daily_total (domain daily)
```

## Run some partitions

Name the partitions with `--partition KEY` (repeatable),
`--partitions FIRST..LAST` (inclusive) or `--partitions all`. `--dry-run`
shows each task's partitions, its *slices*, and writes nothing:

```sh
rflow run --target local orders --partitions 2026-12-01..2026-12-03 --dry-run
```

```json title="Output"
{"dry_run": true, "tasks": {"total": {"outputs": [{"asset": "shop:daily_total", "domain": "daily",
  "count": 3, "slices": [{"key": "2026-12-01", "state": "required"},
  {"key": "2026-12-02", "state": "required"}, {"key": "2026-12-03", "state": "required"}]}]}}}
```

Run them, and read what was recorded:

```sh
rflow run --target local orders --partitions 2026-12-01..2026-12-03 --run-id december > /dev/null 2>&1
rflow inspect --target local --run-id december
```

```json title="Output"
{"state": "succeeded", "tasks": {"total": {"materializations": {"shop:daily_total": {"partitions": {
  "2026-12-01": {"coverage": "value", "size": 4},
  "2026-12-02": {"coverage": "value", "size": 3},
  "2026-12-03": {"coverage": "empty"}}}}}}}
```

The selection is part of the run: running the same partitions again
continues their unfinished run, and other partitions start a run of their
own. `--asset KEY` runs only the tasks that record that asset; the others
are skipped (`not_selected`). From Python, `rflow.local.run(..., partitions=...)` takes a key, a
`FIRST..LAST` range, `"all"` or a list of them.

## Write a partitioned task

The body runs once for all the partitions of its run. `partition_keys(ASSET)`
names them, in order, and `partition_window(ASSET, KEY)` gives a time
partition's `(start, end)` as UTC datetimes (`None` for a static or dynamic
domain). Return a dictionary of partition key to value; a task with one
selected partition may return the bare value.

Return `EMPTY` as a partition's value when it has no data, as `total` does
for 3 December: the partition is recorded as intentionally empty
(`"coverage": "empty"`), which is not the same as missing. A return that
leaves out a selected partition, or adds one, fails the task with
`output_codec` and records nothing.

Any task of the run can ask for its partitions, without recording an asset:
`partition_keys("daily")` takes a domain's name and returns the run's
selected keys, at the membership pinned when the run was submitted. A
domain the run did not select raises `LookupError`.
`run_context().partitions` holds the request as submitted, as a read-only
mapping such as `{"daily": {"range": ("2026-12-01", "2026-12-03")}}`, not
the keys.

## Choose a domain

| Domain | Keys | Example key |
| --- | --- | --- |
| `hourly(timezone="UTC", *, offset=None, name=None)` | one per hour, keyed by its UTC start | `2024-03-01T05:00Z` |
| `daily(timezone="UTC", *, offset=None, name=None)` | one per day | `2024-03-01` |
| `weekly(timezone="UTC", *, week_start, offset=None, name=None)` | one per week, keyed by its first day | `2024-02-26` |
| `monthly(timezone="UTC", *, day=None, offset=None, name=None)` | one per month, from `day` (clamped to the month's last day) | `2024-03` |
| `static(keys, *, name=None)` | the listed keys, in order, at most 4,096 | `us` |
| `dynamic(name)` | the keys you add with `rflow partitions add` | `acme` |
| `multi(*, name=None, **dimensions)` | one per combination of 2 to 8 domains, joined with `\|` | `2024-03-01\|us` |

`offset` moves a window's start (`"6h"`: a day runs from 06:00 to 06:00).
Static and dynamic keys use letters, digits and `_ . : -`, at most 128
characters. A domain without `name=` is named from its definition, such as
`daily`, `daily.America.New_York` or `monthly.day15`. One name with two
definitions is refused with `PARTITION_DOMAIN_CONFLICT`; pass `name=` to
tell them apart.

An asset's *extent* limits the keys it has: `start` and `end` (inclusive),
`exclude` (keys), and `include_open=True` to count the window that has not
ended yet. In YAML, the same declaration goes in the `assets:` section:
`shop:daily_total: {partitions: daily, start: "2026-12-01"}`, or a mapping
such as `{daily: {timezone: America/New_York}}`, `{static: [us, eu]}` or
`{dynamic: customers}`.

## Add and retire dynamic keys

Declare a domain shared by name in the project file's `partitions:`
section: `{kind: dynamic}`, or `{kind: static, keys: [...]}`. Add and retire
a dynamic domain's keys with the operator commands. Each command makes one
new revision, and repeating it writes nothing:

```sh
rflow partitions add customers acme globex --target local > /dev/null
rflow run --target local customers --partitions all --run-id customers-1 > /dev/null 2>&1
rflow partitions retire customers globex --reason "contract ended" --target local > /dev/null
rflow run --target local customers --partition globex --run-id customers-2
```

```text title="Standard error, exit status 2"
rflow: PARTITION_KEY_INVALID: "globex" is not a member of dynamic partition domain customers at revision 3: it is retired (`rflow partitions add customers globex` reintroduces it)
```

A run reads the revision it was submitted at: `--partitions all` means the
members at that moment. `rflow partitions list --domain customers --revision
2` shows an earlier revision, with a retired key's `retired_revision`,
`retired_at_ms` and `retired_reason`; adding the key again brings it back at
a new revision. These keys are not project settings, and no plan shows them.

A static domain's keys change only in the file: the plan shows `update
partition_domain regions (keys added: ...; retired: ...)`. A domain you
remove from the file is only warned about (`PARTITION_DOMAIN_MISSING`); with
`partitions: {on-missing: retire}` the plan retires it. A retired domain
refuses new keys with `PARTITION_DOMAIN_RETIRED`, and comes back as it was
when you declare it again.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `PARTITION_KEY_INVALID`, exit `2` | a key of the wrong form, or a dynamic key that is not a member | use the domain's key form; add the key first |
| `PARTITION_SELECTION_INVALID`, exit `2` | the flow's assets use several domains | prefix the domain: `--partition monthly=2026-12` |
| `PARTITION_SELECTION_TOO_LARGE`, exit `2` | more than 4,096 partitions in one run | split the work with a [backfill](partition-status.md#backfill-partitions) |
| `ASSET_PARTITION_CONFLICT`, exit `2` | an asset bound to another domain than before | an asset keeps its domain; declare a new asset |
| the task fails with `output_codec` | the return does not cover exactly the selected partitions | return one value, or `EMPTY`, per key of `partition_keys` |

## Related

- [Read partitioned inputs](partition-inputs.md) and
  [Find and refresh stale partitions](partition-status.md).
- [9. Backfill past dates](../../learn/tutorial/backfill.md) in the tutorial.
- [`rflow project`](../../reference/cli/project.md) and the
  [project file](../../reference/project-file.md).
