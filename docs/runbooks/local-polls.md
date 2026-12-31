# Poll source snapshots

Poll sealed orders snapshots, repair a missing landing and schedule polls. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Capture from a source on a deployment

On the execution engine a task captures from a named source with a
parameter default; nothing else is declared. The task reads its data after
`src.cursor` and returns a batch (recorded like any `record_assets` result)
or an empty poll:

```python
from rflow.local import source, task


@task(assets=["raw:orders"], record_assets=True, retry={"delay_ms": 1000})
def extract(src=source("orders")):
    rows, cursor = read_after(src.cursor)
    if not rows:
        return src.empty(cursor=cursor, range={"after": src.cursor})
    return src.batch(rows, cursor=cursor,
                     range={"after": src.cursor, "through": cursor},
                     schema={"id": "int64", "amount": "float64"})


@task(after=["extract"],
      gate={"task": "extract", "is": "materialized", "otherwise": "skip"})
def load():
    ...
```

In YAML the input `src: {source: orders}` does the same. One poll of a
source runs at a time across the deployment, and the poll's cursor, range,
reported schema and landed values are accepted together. An empty poll
lands nothing and succeeds; gate its successors as above. Read and reset
sources with:

```sh
rflow sources list --target dev
rflow sources show orders --target dev
rflow sources polls orders --limit 20 --target dev
rflow sources reset orders --cursor 0 --expect-revision 7 --reason "replay from 0" --target dev
```

A poll that was running when the source was reset writes nothing and fails
`source_superseded`; with a `retry` it runs again from the reset cursor.

## Poll a sealed orders snapshot

For the `sample-orders-v1` source, `rflow capture poll` reads a typed snapshot
and derives the cursor, window, schema and batch from that file. An orders
exporter can provide sealed snapshots like this one:

```json
{
  "stream": "sample-orders-v1",
  "sealed_through": 1,
  "columns": [["seq", "uint64"], ["order", "string"], ["quantity", "uint32"]],
  "changes": [{"seq": 1, "order": "A-17", "quantity": 2}]
}
```

Pass the exporter's exact snapshot digest and expected checkpoint revision.
The first window starts at zero. The lower bound is exclusive, and the upper
bound must match `sealed_through`.

```sh
rflow capture init ./orders-polls
rflow capture poll ./orders-polls sample-orders-v1 \
  --snapshot orders-1.json --snapshot-sha256 "$orders_1_digest" \
  --expect-revision 0 --after 0 --through 1
```

A later snapshot sealed through 2 can still include sequence 1. Polling
`--expect-revision 1 --after 1 --through 2` accepts an explicitly completed
empty interval when there are no rows in that window. Earlier batches remain
pending. A correction uses a new sequence number even when its order ID is
unchanged. Rows must be sorted by unique positive sequence; the reader also
supports adding `["currency", "nullable-string"]` as the last column. A schema
change on an empty interval retains the new schema pin without creating a
batch. The file must be a regular file of at most 4 KiB.

Use the same snapshot digest and bounds to recover the original receipt, even
after later polls. A changed snapshot or a window starting at the wrong
checkpoint cannot advance progress. `pending` and `fetch` work on the resulting
batches just as they do for `record`; fetched bytes are the accepted JSON
array of changes in the selected window. This profile reads an immutable export
supplied by the source owner. Scheduling polls and executing destination loads
are separate operations.

A contiguous history of 2–32 settled typed manual windows supports
[passive inactive copy](recovery.md#passive-copy-of-settled-manual-orders-polls).
The copy verifies every original landing without the source snapshots.

### Repair a missing orders landing

For `sample-orders-v1`, repair supports 2–32 settled manual windows and stock
scheduled captures supported by [local recovery](local-schedules.md#restore-a-settled-scheduled-capture-workspace).
This includes an inactive capture workspace with the supported local check,
settled strict ordered sensors, or the [bounded ordered hold](local-schedules.md#restore-a-settled-scheduled-capture-workspace).
Use the workspace under the incarnation that accepted the landing. Fence checked or ordered workspaces with
`recovery-deactivate` before repair. Supply the original revision, commit and
sole materialization ID from the nonempty capture. Use a regular file
containing the exact accepted JSON array of changes, such as a backup made
with `capture fetch`:

```sh
rflow capture repair-landing ./orders-polls sample-orders-v1 \
  --revision "$revision" --commit "$commit" --materialization "$materialization" \
  --file ./landing-backup.json
```

The command verifies the retained typed history, including the original
admission for a scheduled landing, and restores only the selected object in
the workspace's existing `cas` namespace. Run repair as the workspace and
CAS owner. The source export may be offline. The JSON report identifies the
original landing and artifact reference.
Exact bytes already in place succeed without replacement. Wrong backups,
corrupt occupied copies, empty polls, unmatched selectors, and raw histories
are refused. An unresolved ordered load is eligible only when the inactive
workspace satisfies the same exact hold proof as passive copy. If the occupied
copy is corrupt, move it out of the CAS under operator control before repair.
Repair leaves checkpoints, acceptance clocks, checks, holds, receipts, other
objects and consumer progress unchanged. Run verified copy or validation
separately after all needed bytes are present.

### Schedule one typed empty orders poll

Use the existing capture workspace and the `namespace` and `incarnation`
returned by `rflow capture init`. The example below schedules the empty
successor `(1, 2]` at UTC midnight on one civil day. Set `workspace` and
`snapshot` to absolute paths, `snapshot_sha256` to the exporter's exact
digest, and `day` to the chosen UTC date as days since 1970-01-01. Supply
the wake observation from the trusted caller's clock when the tick is due.

```sh
mkdir -m 700 "$workspace/daily-empty-handoff"
(
  umask 077
  python3.13 - "$workspace" "$namespace" "$incarnation" "$snapshot" "$snapshot_sha256" "$day" <<'PY'
import hashlib
import json
import struct
import sys
from pathlib import Path

root, namespace, incarnation, snapshot, snapshot_sha256, day = sys.argv[1:]
root = Path(root)
day = int(day)
tick = day * 86400
# A finite, fixed-offset UTC TZif v1 calendar spanning the wake.
tzif = (b"TZif\0" + bytes(15)
        + struct.pack(">6I2i", 0, 0, 0, 2, 1, 4, tick - 172800, tick + 259200)
        + bytes(8) + b"UTC\0")
with (root / "daily-empty.json").open("x") as profile:
    json.dump({
        "version": 1,
        "native_db": str(root / "native.sqlite"),
        "commands_dir": str(root / "daily-empty-handoff"),
        "namespace": namespace, "incarnation": incarnation,
        "trigger": "daily-empty-orders",
        "first_day": day, "last_day": day,
        "second_of_day": 0, "max_lateness_seconds": 0,
        "tzif": list(tzif),
        "horizon_start_utc": tick - 86400, "horizon_end_utc": tick + 172800,
        "task": "capture-orders",
        "definition": "sha256:" + hashlib.sha256(
            b"fixture-admitted-order-source-reader-v1"
        ).hexdigest(),
        "empty_orders": {
            "request_key": f"schedule-tick-v1:{tick}",
            "snapshot": snapshot, "snapshot_sha256": snapshot_sha256,
            "expected_revision": 1, "after": 1, "through": 2, "schema_version": 2,
        },
        "wake": {
            "observed_utc": tick, "page_days": 1,
            "after_revision": 0, "evaluation_limit": 2,
        },
    }, profile)
PY
)
rflow schedule provision-empty "$workspace/daily-empty.json"
rflow schedule wake-once "$workspace/daily-empty.json"
```

`provision-empty` registers the exact occurrence and its catalog cut together.
It is safe to repeat with the same profile, and conflicting registrations
refuse. Provisioning does not open the export, advance a cursor, or create
an attempt. The keyed profile derives `inputs` and `output_contract`; if
you include those fields, supply both exact pins. Existing pre-provisioned
profiles with both pins and no `request_key` still work with `wake-once` and
`resolve`.

`wake-once` validates the sealed snapshot and rejects a window containing
new rows. On fresh admission it completes the capture, returning
`capture_receipt`. Earlier nonempty batches remain pending. After an uncertain
wake, use `rflow schedule resolve "$workspace/daily-empty.json"`. It can return
the original receipt after the snapshot file is gone. An admission without a
receipt does not grant permission to run the poll again.

An accepted empty poll covers only its own request and exact source window.
For the next day, write a new profile with its own trigger, handoff
directory, `request_key`, sealed snapshot and window, and set
`expected_revision` and `after` to the previous poll's successor checkpoint.
Until that request runs, its `resolve` is inconclusive. `wake-once` refuses
to admit a later request that names the earlier window, after the checkpoint
has advanced past it, with `DAILY_OPERATOR_ADMISSION_STALE`. Provisioning,
waking or resolving the earlier request with a later window is refused.
Neither returns the original receipt.

A refused admission names its reason: `DAILY_OPERATOR_ADMISSION_STALE`,
`_CONFLICT`, `_INVALID`, `_INACTIVE` or `_SCHEDULE_MISMATCH` mean this call
admitted nothing. Do not work around them by retrying under another request;
`_CONFLICT` can mean an earlier call already admitted the occurrence, so
resolve it. Only `DAILY_OPERATOR_ADMISSION_UNCONFIRMED` (a storage or
integrity failure) leaves the outcome unknown: stop and run `rflow schedule
resolve` on the original profile, never `wake-once` again. See the
repository's `docs/development/trigger-launch-binding.md` for the full list.

### Schedule one nonempty orders batch

Use the same owner-private profile and a workspace created by
`rflow capture init`. Choose a distinct trigger and handoff directory for each
exact occurrence. Replace `empty_orders` with `batch_orders`, retaining
`request_key`, snapshot, checkpoint, sequence bounds, and schema version. Add
`member: {"sha256": "sha256:<landing digest>", "bytes": <landing byte count>}`.
Use the digest of `rustflow/scheduled-orders-batch-reader/v1` as `definition`.
As for an empty schedule, omit `inputs` and `output_contract` or supply both
exact pins.

The member pins describe the exact JSON landing array for `(after, through]`,
without a trailing newline. For example, for a V1 snapshot with one matching
row, compute the pins over these bytes:

```sh
rows='[{"seq":1,"order":"A-17","quantity":2}]'
printf '%s' "$rows" | sha256sum
printf '%s' "$rows" | wc -c
```

Use the source owner's exact sealed snapshot digest separately. Both the
snapshot and landing are bounded to 4 KiB. Set the initial window's
`expected_revision` and `after` to zero.

```sh
rflow schedule provision-batch "$workspace/daily-batch.json"
rflow schedule wake-once "$workspace/daily-batch.json"
rflow schedule resolve "$workspace/daily-batch.json"
```

Provisioning registers only metadata. A fresh wake verifies the exact export,
schema, and member, then accepts the batch into the workspace's
`cas` directory. `rflow capture pending` and `rflow capture fetch` use the same
exact batch and materialization IDs. A separately provisioned later empty
occurrence uses the batch's successor checkpoint and leaves that batch
pending. Resolution uses retained metadata and can return the original
receipt even when the export and CAS are unavailable; fetching bytes still
requires the CAS. After an unconfirmed wake, resolve the original handoff.
An admitted attempt without a receipt remains subject to the existing
hold-on-loss policy and cannot be relaunched by wake or resolve.
