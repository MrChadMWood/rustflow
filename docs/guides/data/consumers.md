# Load each new version once
<!-- generated: status consumers -->
<!-- end generated: status consumers -->

A task that loads an asset into somewhere else, such as a warehouse table,
needs the versions of the asset it has not loaded yet: every batch that
landed since its last success, none twice, none lost when a load fails.
Read the asset through a *consumer port*, and the deployment keeps that
progress for it.

You need the project of [Capture new data from a source](sources.md), whose
three polls landed two versions of `raw:orders`.

## Example

`flows/load.py` appends every row it has not loaded yet to
`warehouse.jsonl`, and fails while a file `warehouse-offline` exists:

```python title="flows/load.py"
--8<-- "examples/guides/sources/flows/load.py"
```

The default `landed.unconsumed()` makes `batches` a consumer port, named
`FLOW.TASK.PARAMETER`: here `load.apply.batches`. The apply registered it,
so the two versions that landed since are pending for it:

```sh
rflow consumers pending load.apply.batches --target local
```

```json title="Output"
{"consumer": "load.apply.batches", "pending": [
  {"asset": "raw:orders", "run": "first", "partition": null},
  {"asset": "raw:orders", "run": "third", "partition": null}]}
```

## A failed load gives its versions back

```sh
touch warehouse-offline
rflow run --target local load --run-id load-1 > /dev/null
```

```text title="Standard error, exit status 1"
rflow: RUN_FAILED: run load-1 failed; see `rflow deploy inspect --run-id load-1 --target local`
```

```sh
rflow consumers show load.apply.batches --target local
```

```json title="Output"
{"consumer": {"name": "load.apply.batches", "pending": 2, "confirmed": 0},
 "applications": [{"run": "load-1", "state": "void", "reason": "failed"},
                  {"run": "load-1", "state": "void", "reason": "failed"}]}
```

The versions given to the failed run are `void`: pending again. Bring the
warehouse back and load them:

```sh
rm warehouse-offline
rflow run --target local load --run-id load-2 > /dev/null 2>&1
rflow consumers show load.apply.batches --target local
```

```json title="Output"
{"consumer": {"name": "load.apply.batches", "pending": 0, "confirmed": 2},
 "applications": [{"run": "load-2", "state": "confirmed"}, {"run": "load-2", "state": "confirmed"}]}
```

When the task succeeds, its versions are *confirmed* and never given again.
A run with nothing pending skips the task without running it:

```sh
rflow run --target local load --run-id load-3 > /dev/null 2>&1
rflow inspect --target local --run-id load-3
```

```json title="Output"
{"state": "succeeded", "tasks": {"apply": {"state": "skipped", "failure": "nothing_pending"}}}
```

## Declare a consumer port

The parameter receives `Batches`: the oldest versions of the asset this
consumer has not consumed, at most 32, oldest first. Each `Batch` has its
partition `key` (`""` for an unpartitioned asset), the `commit` that
materialized it, `accepted_at` and its `value`.

A task that fails, is cancelled before it starts or is skipped gives its
versions back. A retry, a resumed deferral and a recovered attempt get the
same versions and the same `batches.operation_id`: write it to the
destination in the transaction that writes the data, as `apply` does, so a
repeated attempt can find out that the load already happened.

The options, all optional:

| Option | Default | Meaning |
| --- | --- | --- |
| `limit` (first positional) | 32 | at most this many versions per run, up to 256 |
| `versions=` | `"latest"` | only the newest version of each partition; `"all"` gives every version, in arrival order |
| `order=` | `"arrival"` | one run holds versions at a time, oldest first; `"independent"` lets concurrent runs take different versions |
| `start=` | none | a UTC date or instant: versions accepted before it are never pending. Without it a new consumer starts at the oldest retained version |
| `name=` | `FLOW.TASK.PARAMETER` | the consumer's name; keep it when you rename the task to keep its progress |
| `allow_empty=` | `False` | run with an empty `Batches` instead of skipping |

In a YAML manifest, the port is an `inputs` entry with `unconsumed: true`:
`batches: {asset: raw:orders, unconsumed: true, versions: all}`.

## Confirm part of a batch, or nothing changed

`batches.confirm(count)` confirms only the first `count` versions; the rest
are pending again. It also records `changed_rows=` and a `receipt=` (the
destination's own transaction id, at most 512 bytes), which `rflow
consumers show` reports. A load that found every row already applied
returns `UNCHANGED` (from `rflow.local`): its versions are confirmed, but
its output gets no new version, so nothing downstream sees a change.

## Never apply a version twice

When the destination cannot tell a repeated write from a new one, declare
the task `once=True`. The versions each run is given are then its *once
targets*, and every unpartitioned asset the task records is written by one
run at a time:

```python
@task(assets=["dest:orders"], record_assets=True, once=True)
def apply(batches=landed.unconsumed(versions="all")):
    ...
```

If the worker is lost, or the body fails after it started, the task is held
(`rflow recovery list`) instead of retried. Its versions stay `admitted` to
the held run, a late completion from the lost worker is refused, and
unrelated work continues. Decide with
[`rflow recovery resolve`](../run/held-task.md):

| Action | What happens to the versions |
| --- | --- |
| `reconcile-completion --consumed RECEIPT` | the destination shows the load happened: they are confirmed, without running again |
| `authorise-repeat` | the held run runs once more, with the same versions and `operation_id` |
| `established-non-start` | the body never started: they are pending again |
| `release-exclusion` | other runs may write the target; the versions stay with the held run |
| `abandon` | they are recorded `skipped`; `rflow consumers reprocess` rebuilds |

`rflow consumers show` lists the `operation` of every application, so you
can look it up in the destination. A
[recovery evaluator](../deploy/shared-deployment.md#recovery-evaluators)
allowed `reconcile_completion` can do the lookup for you.

## Operate consumers

```sh
rflow consumers list --target local
rflow consumers skip load.apply.batches --limit 2 --target local
rflow consumers reprocess load.apply.batches --target local
```

`skip` marks the oldest pending versions `skipped`: they are never
delivered, and the skipped rows record the gap. `reprocess` starts a new
generation in which every retained version is pending again, to rebuild
the destination; it is refused with `CONSUMER_BUSY` while a run holds
versions. A version a consumer has not confirmed or skipped is kept by
[retention](../deploy/retention.md#consumers), however old. A consumer the
flow no longer declares is `removed` by the plan, which warns
`CONSUMER_REMOVED`: its pending versions stay kept until you skip them.

## Start a load while versions are pending

A trigger with the condition `{consumer: NAME, is: pending}` starts its
flow while the consumer has pending versions, so a backlog is loaded even
when the newest poll found nothing:

```yaml
triggers:
  backlog:
    flow: load
    when: {consumer: load.apply.batches, is: pending}
    every: 1m
```

It starts one run at a time, and one per distinct evidence: the consumer's
generation, pending count and oldest pending version. A backfill over a
flow with a consumer port gives each member the oldest pending versions,
and a member that finds nothing pending is skipped (`nothing_pending`).

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `skipped`, `nothing_pending` | every version was confirmed or skipped | nothing; set `allow_empty=True` to run anyway |
| the task is held in `rflow recovery list` | a `once=True` load was lost or failed after it started | decide with `rflow recovery resolve`, as above |
| `ONCE_CONSUMER_TARGETS`, exit `2` | `once={"asset": ...}` on a consumer task | use `once=True` |
| `CONSUMER_BUSY`, exit `2` | `reprocess` while a run holds versions | wait for the run, or cancel it |

## Related

- [Capture new data from a source](sources.md).
- [Decide a held task](../run/held-task.md).
- [Triggers](../../reference/project-file.md#triggers) in the project file.
