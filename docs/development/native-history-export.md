# Native outcome history export

`flow_store::native_history::{HistoryOutbox, HistoryArchive}` is the trusted
exporter interface for native SQLite and PostgreSQL. The first terminal
acceptance inserts an outbox event in the same transaction as the immutable
receipt. Its event ID is the native commit ID in the coordination namespace.
This dataset is a typed outcome summary, not an artifact export, lineage
projection, or substitute for native indexed receipt lookup.

1. `reserve_history(limit)` serializes exporters in a short native transaction.
   It first resumes the single outstanding batch regardless of the requested
   page size. Otherwise it selects up to 256 committed, unassigned events,
   ordered by binary commit ID for deterministic membership, and binds every
   selected row to one batch ID atomically. Legacy delivery ACK does not affect
   this selection. Unassigned events remain eligible even if their IDs sort
   before already published events. There is no event ID or time watermark.
2. In a pre-provisioned, durable, operator-owned directory, write one typed
   Parquet file with one row group per nonempty batch. It contains event ID,
   invocation run/revision/task, attempt epoch, succeeded boolean, and outcome
   digest. Sort by event ID; do not shard by run, task or date. Install the
   content-addressed file without replacement and sync file and directory
   before installing the immutable batch manifest. Replaying an existing
   manifest validates its exact members, file identity and typed rows. A
   conflicting final name is never overwritten.
3. After the manifest file and its directory entry are durable, the publisher
   returns a proof to `acknowledge_history`. The store checks the exact reserved
   batch, writes the manifest hash/size, and acknowledges only that batch in
   one transaction. Repeating the same proof is harmless. `history_batch(id)`
   returns the preserved exact membership and, after ACK, its committed pin.

`HistoryArchive::export_next` performs one such cycle and flushes a nonempty
partial batch immediately; a future scheduler owns the idle polling bound. The
limits are provisional safety bounds (256 rows, 1 MiB Parquet, 64 KiB JSON),
not workload-qualified sizing. The Apache Parquet crate is locked to 60.2.0
with defaults off: no Arrow, async, external storage, or optional codecs. The
initial files are uncompressed; layout and codec tuning remain to be measured.

## Recovery and snapshot join

Before reservation commit nothing is assigned. After reservation commit but
before writing the manifest, the same rows remain assigned; durable orphan
data is reusable by hash. After manifest publication but before ACK, rerun
against the same directory. Recovery verifies the manifest and Parquet before
ACK. If ACK committed but its response was lost, recover the result by the
same batch ID; a fresh export cycle can also proceed to the next batch. Inactive
restore retains SQL membership and pins, not the archive files themselves;
operators must preserve the matching archive root. Independent writable copies
or exporters configured with different archive roots are unsupported.

The batch format `rustflow.native-outcome-batch.v1` is represented by
`flow_model::native_history::BatchManifest`. Pin the **acknowledged** manifest
by its relative `path`, `sha256` (including the `sha256:` prefix) and byte
`size`. It pins the Parquet object the same way and enumerates the sorted
exact `member_ids`, not an interval or watermark. Offline readers can use
`BatchManifest::decode_pinned` to validate the pin and manifest; neither a
directory glob nor a manifest on disk alone proves
SQL acknowledgement. Batch IDs bind namespace, reservation incarnation and
exact member IDs; they are not native read cuts, freshness, coverage, or
snapshot-generation IDs. Snapshot producers must capture their native cut and
select acknowledged archive pins for their versioned generation independently.

This path is append-only: it never removes files, SQL membership or committed
batch evidence, including evidence still needed by readers and replay. Do not
delete staging, orphan or superseded-looking objects by age or directory glob.
Switching to a compacted current generation and reclaiming old files are not
enabled here: they need a conditional generation registry and authoritative
reader, recovery, snapshot and retention roots. Object-store publication,
scheduled export and public catalog wiring are also outside this path.

## Focused verification

```sh
cargo test --locked -p flow-store --lib native_history::tests::
```

The SQLite fixture exercises reopen before publication, a durable data file
without a manifest, concurrent manifest publication, reopen before ACK,
idempotent ACK, a corrupt final file that leaves the batch reserved,
and recovery of both pending and acknowledged pins through inactive restore.
The [real PostgreSQL outbox
fixture](native-task-postgres-outbox.md#standalone-real-server-verification)
also exercises the late commit and acceptance rollback cases on this interface.
