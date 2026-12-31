# Load each new version once

A task that loads an asset into somewhere else, such as a warehouse table,
needs the versions of the asset it has not loaded yet: every batch that
landed since its last success, none twice, none lost when a load fails.
Read the asset through a *consumer port* and the deployment keeps that
progress for it.

## Declare a consumer port

Give the parameter the default `ASSET.unconsumed()`:

```python
from rflow.local import asset, static, task

landing = asset("raw:orders", partitions=static(["p1", "p2", "p3"], name="batches"))


@task(assets=["dest:orders"], record_assets=True)
def apply(batches=landing.unconsumed()):
    with warehouse.transaction() as tx:
        for batch in batches:
            tx.merge(batch.value)
        tx.record_operation(batches.operation_id)
    return tx.rows()
```

The parameter receives `Batches`: the oldest versions of the asset this
consumer has not consumed, at most 32, oldest first. Each `Batch` has its
partition `key` (`""` for an unpartitioned asset), the `commit` that
materialized it, `accepted_at` and its `value`. Nothing else is declared:
the consumer is named `FLOW.TASK.PARAMETER`, here `load.apply.batches`.

When the task succeeds, its versions are *confirmed* and are not given
again. When it fails, is cancelled before it starts or is skipped, they
are pending again for the next run. A retry, a resumed deferral and a
recovered attempt get the same versions and the same
`batches.operation_id`: write it to the destination in the transaction
that writes the data, so a repeated attempt can find out that the load
already happened. With nothing pending the task is skipped
(`nothing_pending`) without running.

The options, all optional:

| Option | Default | Meaning |
| --- | --- | --- |
| `limit` (first positional) | 32 | at most this many versions per run, up to 256 |
| `versions=` | `"latest"` | only the newest version of each partition; `"all"` gives every version, in arrival order |
| `order=` | `"arrival"` | one run holds versions at a time, oldest first; `"independent"` lets concurrent runs take different versions |
| `start=` | none | a UTC date or instant: versions accepted before it are never pending. Without it a new consumer starts at the oldest retained version |
| `name=` | `FLOW.TASK.PARAMETER` | the consumer's name; keep it when you rename the task to keep its progress |
| `allow_empty=` | `False` | run with an empty `Batches` instead of skipping |

In a YAML DAG, the port is an `inputs` entry with `unconsumed: true`:

```yaml
producers:
  apply:
    callable: tasks.apply
    record_assets: [dest:orders]
    inputs:
      batches: {asset: raw:orders, unconsumed: true, versions: all}
```

## Confirm part of a batch, or nothing changed

`batches.confirm(count)` confirms only the first `count` versions; the
rest are pending again. `confirm` also records `changed_rows=` and a
`receipt=` (the destination's own transaction id, at most 512 bytes),
which `rflow consumers show` reports.

A load that found every row already applied changed nothing: return
`UNCHANGED` (from `rflow.local`) as its output. The success is accepted
and its versions are confirmed, but the output gets no new version, so
nothing downstream sees a change.

```python
    batches.confirm(changed_rows=changed)
    return UNCHANGED if changed == 0 else rows
```

## Operate consumers

On a project target, `rflow project apply` registers every consumer port,
so versions are kept for it from then on.

```sh
rflow consumers list --target shared
rflow consumers show load.apply.batches --target shared
rflow consumers pending load.apply.batches --target shared
rflow consumers skip load.apply.batches --limit 2 --target shared
rflow consumers reprocess load.apply.batches --target shared
```

`show` lists the consumer's applications: each version it was given,
`admitted` (a run has it), `confirmed`, `void` (its run failed; pending
again) or `skipped`. `skip` marks the oldest pending versions `skipped`:
they are never delivered, and the skipped rows record the gap.
`reprocess` starts a new generation in which every retained version is
pending again, to rebuild the destination; it is refused with
`CONSUMER_BUSY` while a run holds versions.

A version a consumer has not confirmed or skipped is kept by
[retention](retention.md#consumers) for reason `unconsumed`, however old.

## Start a load while versions are pending

A trigger with the condition `{consumer: NAME, is: pending}` starts its
flow while the consumer has pending versions, so a backlog is loaded even
when the newest poll of the source found nothing:

```yaml
triggers:
  backlog:
    flow: load
    when: {consumer: load.apply.batches, is: pending}
    every: 1m
```

It starts one run at a time (none while its run is outstanding) and, like
any whole-asset trigger, one per distinct evidence: the consumer's
generation, pending count and oldest pending version. A load that fails
and leaves the same versions pending is started again when that evidence
changes, for example when a newer version lands; `rflow triggers show`
reports the leaf `pending` or `nothing_pending` with the count. See
[triggers](../formats/project-file.md#triggers).

The flow that captures the versions is started by a schedule, a sensor or
a run of its own. Their cursors are not the source's: a sensor's cursor
says which requests it made, the source's cursor (`rflow sources show`)
what the capturing task has read, and a sensor reset or a replayed
request never moves the source.

A backfill over a flow with a consumer port selects like any run: each
member gets the oldest pending versions, up to the port's `limit`, and a
member that finds nothing pending is skipped (`nothing_pending`). With
`--order sequential` the members take the versions in arrival order.

## See consumers and sources in a plan

`rflow project plan` lists under each flow the consumers and sources it
adds or removes, and its JSON carries every one on the flow's action
(`consumers`: `name`, `asset`, `task`, `change` `added`, `kept` or
`removed`, and `pending`; `sources`: `name`, `task`, `change` and the
source's `revision`; a source is `added`, revision 0, until its first poll
writes it):

```text
create flow extract
  added source orders (revision 0)
create flow load
  added consumer load.apply.batches of raw:orders (0 pending)
```

A consumer the flow no longer declares is `removed` with what is still
pending for it, and the plan warns `CONSUMER_REMOVED`: its pending versions
stay kept by retention until `rflow consumers skip NAME` records them.
`rflow project apply` prints the same lines.
