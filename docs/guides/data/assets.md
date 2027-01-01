# Declare assets and materialize them
<!-- generated: status assets -->

!!! info "Status"

    **Assets:** available; a plan that combines it with certain other features or options is refused before anything runs: [`ASSET_PRODUCERS`](../../reference/diagnostics.md#ASSET_PRODUCERS), [`ASSET_SELECTION_OUTSIDE_MATERIALIZATION`](../../reference/diagnostics.md#ASSET_SELECTION_OUTSIDE_MATERIALIZATION), [`CHECKS_WITHOUT_RECORDED_ASSETS`](../../reference/diagnostics.md#CHECKS_WITHOUT_RECORDED_ASSETS), [`DEADLINE_IN_MATERIALIZATION`](../../reference/diagnostics.md#DEADLINE_IN_MATERIALIZATION), [`DEADLINE_WITH_ASSETS`](../../reference/diagnostics.md#DEADLINE_WITH_ASSETS), [`HOOK_WITH_ASSETS`](../../reference/diagnostics.md#HOOK_WITH_ASSETS), [`OBJECTS_IN_MATERIALIZATION`](../../reference/diagnostics.md#OBJECTS_IN_MATERIALIZATION), [`OBJECTS_WITH_UNRECORDED_ASSETS`](../../reference/diagnostics.md#OBJECTS_WITH_UNRECORDED_ASSETS), [`PLAN_TOO_LARGE_FOR_ROUTE`](../../reference/diagnostics.md#PLAN_TOO_LARGE_FOR_ROUTE), [`RECORDED_ASSETS_ROUTE`](../../reference/diagnostics.md#RECORDED_ASSETS_ROUTE), [`RECORDED_ASSETS_TASK`](../../reference/diagnostics.md#RECORDED_ASSETS_TASK), [`RECORD_ASSETS_REQUEST_SCOPE`](../../reference/diagnostics.md#RECORD_ASSETS_REQUEST_SCOPE), [`REQUESTED_ASSET_AND_ASSETS`](../../reference/diagnostics.md#REQUESTED_ASSET_AND_ASSETS), [`SEMANTIC_YIELD_OUTSIDE_MATERIALIZATION`](../../reference/diagnostics.md#SEMANTIC_YIELD_OUTSIDE_MATERIALIZATION), [`TRIGGER_RULE_WITH_ASSETS`](../../reference/diagnostics.md#TRIGGER_RULE_WITH_ASSETS).

    [Feature status](../../reference/feature-status.md) lists every feature.

<!-- end generated: status assets -->

An *asset* is a named piece of data a task produces, such as a table or a
file. When a task declares the assets it produces, each run records a
*materialization* of every one: which run and task wrote which version.
Tasks can read an asset instead of naming the task that makes it, and you
can materialize only the assets you choose.

You need an empty directory. The [tutorial](../../learn/tutorial/assets.md)
introduces assets in a smaller flow.

## Example

Save this as `orders.py`:

```python title="orders.py"
--8<-- "examples/guides/assets/orders.py"
```

`load` produces two assets and returns them as an `AssetResult`, keyed by
asset. `regions` produces one asset per region and reads `shop:totals`
through `totals.data()`, so it runs after `load`. Run it:

```sh
rflow run orders.py --db orders.sqlite
```

```json title="Output"
{"state": "succeeded", "tasks": {
  "load": {"state": "succeeded", "materializations": {
    "shop:orders": {"coverage": "value", "size": 72, "digest": "sha256:…"},
    "shop:totals": {"coverage": "value", "size": 20, "digest": "sha256:…"}}},
  "regions": {"state": "succeeded", "materializations": {
    "shop:eu": {"coverage": "value"}, "shop:us": {"coverage": "value"}}}}}
```

## Declare an asset

`asset(KEY, ...)` at the top of the module names an asset and describes it:
`description`, `owners` and, for its columns, `roles` (see
[Declare asset roles](asset-roles.md)). A key is `NAMESPACE:NAME`. The
planner reads these calls without running the file, so their arguments are
literal values. A task lists the assets it produces in `assets=[...]`;
declaring them there is what records them.

What the task returns is recorded as its assets:

- a task with one asset returns its value, which other tasks can also take
  as an input;
- a task with several returns a dictionary keyed by asset, or an
  `AssetResult(values, checks=...)` when it also reports
  [checks](checks.md);
- `COMPLETED_EMPTY` as an asset's value records it as intentionally empty.

## Read an asset in another task

A parameter whose default is `ASSET.data()` receives the asset's newest
value when the task runs, and makes the task run after its producer. No
`inputs` entry is needed. In YAML, the same port is an `inputs` entry
`{asset: shop:totals}`.

## Materialize only some assets

`rflow materialize` runs the flow like `rflow run`, and `--asset KEY`
(repeatable) runs only the producers of those keys and the tasks they
need. `--dry-run` shows what would run and writes nothing:

```sh
rflow materialize orders.py --db orders.sqlite --asset shop:eu --dry-run
```

```json title="Output"
{"dry_run": true, "assets": {"regions": ["shop:eu"]}, "not_selected": ["load", "read_orders"],
 "tasks": {"regions": {"outputs": [{"asset": "shop:eu", "states": {"required": 1}}],
                       "inputs": [{"asset": "shop:totals", "parameter": "totals"}]}}}
```

`assets` names what each task would record. `tasks` lists the asset
inputs and outputs of the tasks that would run: `regions` would write only
`shop:eu`, and reads `shop:totals`.

```sh
rflow materialize orders.py --db orders.sqlite --asset shop:eu
```

```json title="Output"
{"state": "succeeded", "tasks": {
  "read_orders": {"state": "skipped", "failure": "not_selected"},
  "load": {"state": "skipped", "failure": "not_selected"},
  "regions": {"state": "succeeded", "materializations": {"shop:eu": {"coverage": "value"}}}}}
```

`regions` is declared `subsettable=True` and takes a `requested_assets`
parameter, so it produced only `shop:eu`. It read the `shop:totals` that
the first run recorded; `load` did not run again. A producer that is not
subsettable records all of its assets.

## See an asset's newest version

```sh
rflow inspect-materialization shop:eu --db orders.sqlite
```

```json title="Output"
{"asset": "shop:eu", "materialization": {"run": "run-…-2", "task": "regions", "value": 1250,
  "size": 4, "digest": "sha256:…", "checks": {}}}
```

The answer names the run and the task that recorded the asset, its check
verdicts and, for a small plain value, the value. It exits `1` with
`"materialization": null` for an asset that has none yet.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `SELECT_UNKNOWN_ASSET`, exit `2` | `--asset` names a key no task declares | check the key with `rflow list` |
| the task fails with `output_codec` | the returned dictionary does not have exactly the declared keys | return one value per declared asset |
| a task that records several assets passes no value | another task takes it as an input | read one asset with `ASSET.data()`, or order with `after=` |

## Related

- [Check an asset](checks.md) and [Partition assets](partitions.md).
- [Declare asset roles](asset-roles.md).
- [`rflow materialize`](../../reference/cli/materialize.md) and
  [`rflow inspect-materialization`](../../reference/cli/inspect-materialization.md).
- [How a run executes](../../concepts/execution.md).
