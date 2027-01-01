# Check an asset
<!-- generated: status checks -->
<!-- end generated: status checks -->

A *check* is a named pass-or-fail verdict about an asset, computed by the
task that produces it and stored with the version it checked. Declare
checks to keep a record of data quality, and gate later tasks on them so
that nothing is published from a version that failed.

You need a flow that [declares an asset](assets.md); the example below is
complete.

## Example

Save this as `orders.py`:

```python title="orders.py"
--8<-- "examples/guides/checks/orders.py"
```

`load` declares three checks on `shop:orders` and reports a verdict for
each in its `AssetResult`. `publish` runs only when the newest version of
`shop:orders` passed its checks. Run it:

```sh
rflow run orders.py --db orders.sqlite
```

```json title="Output"
{"state": "succeeded", "tasks": {
  "load": {"state": "succeeded", "materializations": {"shop:orders": {"checks": {
    "has_rows": {"severity": "error", "verdict": "pass"},
    "ids_unique": {"severity": "warn", "verdict": "pass"},
    "positive": {"severity": "error", "verdict": "pass"}}}}},
  "publish": {"state": "succeeded", "value": "published"}}}
```

## When a check fails

Add a refund with a negative amount, and run again:

```sh
touch refund.txt
rflow run orders.py --db orders.sqlite
```

```json title="Output"
{"state": "succeeded", "tasks": {
  "load": {"state": "succeeded", "materializations": {"shop:orders": {"checks": {
    "positive": {"severity": "error", "verdict": "fail"}}}}},
  "publish": {"state": "skipped", "failure": "gate_unsatisfied"}}}
```

A verdict never fails the task: `load` succeeded and its version of
`shop:orders` is recorded, with `positive` failed. The gate on `publish`
did not admit that version, so `publish` was skipped. A skip is what the
gate asks for, so the run's state is `succeeded` and the command exits `0`.
To make a failed check fail the run, gate with `"otherwise": "fail"`.

## Declare checks and report verdicts

`checks=` on `@task` maps each check's name to the asset it checks, or to
`{"asset": KEY, "severity": "error" | "warn"}`; the default severity is
`error`. The task returns `AssetResult(values, checks={NAME: verdict})`:

| Verdict | Meaning |
| --- | --- |
| `True` | `pass` |
| `False` | `fail` |
| `"error"` | the check itself could not be computed |
| left out | `not_run`: the engine records the check as not run |

A verdict for an undeclared check, a task that reports `"not_run"` itself,
or a verdict for a partition the task returned no value for fails the task
with `output_codec`, and nothing is recorded. For a partitioned asset,
report one verdict per partition, as
[Partition assets](partitions.md#write-a-partitioned-task) shows.

## Guard later tasks with a gate

`gate={"asset": KEY, "is": "checked", "otherwise": "skip"}` admits the task
only when the asset's newest version passed every check of severity
`error`. A failed `warn` check is recorded but does not stop the gate. With
`"otherwise": "fail"` the task fails instead of being skipped, and with
`"wait"` it waits for a version that passes.

A gate reads the version's own verdicts: a version whose checks failed, or
that reported none, never borrows the pass of an earlier version. A task
that only reads the asset with `ASSET.data()` and has no gate runs on the
newest version whatever its verdicts.

## See the verdicts

```sh
rflow inspect-materialization shop:orders --db orders.sqlite
```

```json title="Output"
{"asset": "shop:orders", "materialization": {"task": "load", "checks": {
  "has_rows": {"severity": "error", "verdict": "pass"},
  "ids_unique": {"severity": "warn", "verdict": "pass"},
  "positive": {"severity": "error", "verdict": "fail"}}}}
```

The catalog shows each asset's status from the same records: `check_failed`
names the failing check, and `healthy` means the newest version passed.
OpenLineage events carry one assertion per evaluated check.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| the task fails with `output_codec` | a verdict for an undeclared check, or `"not_run"` reported | report only declared checks, and leave out the ones you did not run |
| `skipped`, `gate_unsatisfied` | the newest version failed an `error` check | fix the data and run again; the next version is judged on its own |

## Related

- [Declare assets and materialize them](assets.md).
- [Process days in order](streams.md): gates on the previous position.
- [`rflow inspect-materialization`](../../reference/cli/inspect-materialization.md).
- [What RustFlow guarantees](../../concepts/guarantees.md).
