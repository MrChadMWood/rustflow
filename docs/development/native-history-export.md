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

## Exact references for a retirement proposal

`HistoryArchive::read_batch_references` consumes an exact retained
`OutcomeBatch` from `HistoryOutbox::history_batch` (or a trusted native read
cut) and the matching archive directory. For an acknowledged batch it verifies
the SQL manifest pin; for a reservation it checks the manifest at the
batch-derived path against the reserved identity and exact member IDs. In
both cases it checks the Parquet bytes against the manifest and returns the two
exact `ObjectPin`s. A pre-ACK result protects the objects replay can still use.
The read performs no recovery or ACK and does not establish crash durability;
the publisher still syncs the files and verifies typed rows before ACK.
`None` means the reservation has no visible manifest yet. A writer may still
be staging or have installed Parquet before the manifest; neither `None` nor
a read error is permission to drop those objects.

A published SQLite catalog root's `archives` list addresses generation-local
copies of the acknowledged manifest bytes. Keep the pinned generation and
resolve each copy with `flow_inspect::catalog::member_path` for
`MemberKind::ArchiveManifest`. Match the reference's digest and size to the
acknowledged pin, then verify the copy with `BatchManifest::decode_pinned`
using the original archive pin; the manifest pins the exact Parquet object.
The catalog copy and the original are separate objects: catalog reference
digests omit the `sha256:` prefix, and paths belong to their respective
stores. The browser currently inspects catalog metadata only. A successor
catalog can select a different manifest; its references cannot stand in for
the earlier reader's references or for the pending export's batch record.

## Local catalog publication handoff

After the SQL read, the publisher keeps the same archive directory handle
while preparing the catalog. It verifies the selected acknowledged manifest
and Parquet bytes before staging their catalog references. It seals the exact
candidate root at `generations/<generation>/root.json` and syncs it and its
directory before exposing it as `catalog-v1.json` by atomic rename. A reader
holding the earlier root can still resolve it and its generation-local copies
after the current root changes. Existing acknowledged SQL batch records keep
their pins; pending exports keep their own reservations and replay independently
of the catalog switch.

After preparation and before renaming, the publisher revalidates every
selected manifest and its Parquet object against the same acknowledged SQL
selection. `CATALOG_ARCHIVE_UNAVAILABLE` refuses the switch if that proof is
missing or invalid, leaving the current root alone. The candidate root and
members can still exist on disk. If the rename succeeds but the final
destination sync fails, `CATALOG_PUBLICATION_UNKNOWN` means the new root may
already have reached a reader, with crash durability unresolved. Retain the
previous and candidate roots. On reopen, a byte-for-byte comparison against
a known candidate can establish which root is current; an unequal head
cannot establish whether the candidate was ever served. `root.json` by itself
is only prepared content, not evidence of publication or a reader
registration. The reader must pin the exact bytes of a root it actually
observed, or obtain publication evidence from an authoritative writer.

The next integration input is a registry cut, scoped to one archive, for a
conditional generation switch: the expected current generation and its exact
successor pins; each retained catalog generation's exact root bytes (or an
immutable locator, digest and size), native cut and archive pins; and the
retained SQL batch identities and pins needed by replay and supported
restores. Protect a catalog export's archive selection across the read-cut
handoff to file publication and retain its registration through the
supported reader-retention window. The writer must record the exact
candidate before replacement can expose it and keep that candidate
protected while the result is unknown. Fence new registrations and
in-flight exports against the same switch decision, including reservations
where no manifest is visible. Compare proposed retirements by archive scope and
complete object pin against the union of those inputs. The SQL read still
commits before filesystem preparation, and root replacement is unconditional.
The local check relies on append-only writers: it cannot exclude removal
between verification and rename, identify a superseded but possibly served
candidate after an ambiguous result, or enforce a reader-retention window.
Workspace `RetentionRoot` covers blobs,
acceptances, candidates and workflows; it does not supply these archive
references. The adapter provides positive references for supplied records,
with no complete inventory or unreferenced verdict.

Retention stays append-only. Do not remove staging, orphan or superseded
objects by age or directory glob. Compaction and reclamation require the
registry and coverage above. Object-store publication, scheduled export and
public catalog wiring are outside this path.

## Focused verification

```sh
cargo test --offline --locked -j2 -p flow-store --lib native_history::tests::
cargo test --offline --locked -j2 -p flow-cli --bin flow \
  successor_catalog_preserves_exact_reader_and_export_recovery_references
```

The SQLite fixture exercises reopen before publication, a durable data file
without a manifest, concurrent manifest publication, reopen before ACK,
idempotent ACK, a corrupt final file that leaves the batch reserved,
and recovery of both pending and acknowledged pins through inactive restore.
The catalog fixture publishes two actual SQLite catalog generations with
different acknowledged archive batches, then reopens the first generation's
sealed root and validates its exact archive member after the successor is
current. It also simulates an unavailable Parquet path after preparation and
an unknown result at the final directory sync; only the latter changes the
visible root. A third, pre-ACK manifest is independently required by export
recovery, which replays and ACKs the same pin after reopen. This exercises the
inputs to a future switch, without running a compactor or registering reader
lifetime.
The [real PostgreSQL outbox
fixture](native-task-postgres-outbox.md#standalone-real-server-verification)
also exercises the late commit and acceptance rollback cases on this interface.
